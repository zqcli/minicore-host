//! Real owners and Runtime through typed, OS-pipe stdio and TLS WSS adapters.
use crate::common::*;
use crate::wss_common;
use minicore_host::*;
use minicore_host_core::*;
use minicore_host_protocol::*;
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

async fn agent_target(client: &HostClient, session: &SessionClient) -> AgentRef {
    AgentRef {
        host_id: client.initial_info().host_id.clone(),
        agent_id: session.info(CallOptions::default()).await.unwrap().agent_id,
    }
}
fn change_agent(target: AgentRef, name: &str, revision: u64) -> AgentUpdateRequest {
    AgentUpdateRequest {
        target,
        operation_id: OperationId::new().unwrap(),
        expected_config_revision: revision,
        changes: AgentUpdateChanges {
            name: Some(name.into()),
            config: AgentConfigPatch {
                role: Some(Role {
                    name: "new default role".into(),
                    ..Role::default()
                }),
                ..Default::default()
            },
        },
    }
}
fn change_session(title: NullablePatch<String>, role: &str) -> SessionUpdateChanges {
    SessionUpdateChanges {
        reset_remote: false,
        title,
        config: SessionConfigPatch {
            role: Some(Role {
                name: role.into(),
                ..Role::default()
            }),
            ..Default::default()
        },
    }
}

async fn exercise(client: HostClient, reader: HostClient) {
    let session = create(&client).await;
    let agent = agent_target(&client, &session).await;
    session
        .pause(BindingExpectation::Current {}, op_id(), options(2000))
        .await
        .unwrap();
    let original = session.info(options(2000)).await.unwrap();
    let receipt = client
        .update_agent(
            change_agent(agent.clone(), "renamed Agent", 0),
            options(2000),
        )
        .await
        .unwrap();
    assert_eq!(
        receipt.result,
        MetadataUpdateResult::Committed { config_revision: 1 }
    );
    let current = session.info(options(2000)).await.unwrap();
    assert_eq!(
        current.config, original.config,
        "Agent defaults must not rewrite the existing Session"
    );
    assert_eq!(current.agent_config_revision, 0);
    let next = client
        .create_session(
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: agent.clone(),
                mode: None,
                overrides: None,
                initial_message: None,
            },
            options(2000),
        )
        .await
        .unwrap();
    let next = client.session(next.session_id.unwrap());
    assert_eq!(
        next.info(options(2000)).await.unwrap().config.role.name,
        "new default role"
    );
    assert_eq!(
        next.info(options(2000))
            .await
            .unwrap()
            .agent_config_revision,
        1
    );
    let update = session
        .update(
            BindingExpectation::Current {},
            op_id(),
            0,
            change_session(NullablePatch::Set("new title".into()), "Session-only role"),
            options(2000),
        )
        .await
        .unwrap();
    assert_eq!(
        update.result,
        MetadataUpdateResult::Committed { config_revision: 1 }
    );
    assert_eq!(
        session.info(options(2000)).await.unwrap().title.as_deref(),
        Some("new title")
    );
    assert_eq!(
        next.info(options(2000)).await.unwrap().config.role.name,
        "new default role"
    );
    assert_eq!(
        client
            .agent(agent.clone(), options(2000))
            .await
            .unwrap()
            .info
            .name,
        "renamed Agent"
    );
    session
        .update(
            BindingExpectation::Current {},
            op_id(),
            1,
            change_session(NullablePatch::Clear, "Session-only role"),
            options(2000),
        )
        .await
        .unwrap();
    assert_eq!(session.info(options(2000)).await.unwrap().title, None);
    let err = session
        .update(
            BindingExpectation::Current {},
            op_id(),
            0,
            change_session(NullablePatch::Set("stale".into()), "Session-only role"),
            options(2000),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, CallError::Business(f) if f.kind() == Some(FaultKind::SessionConfigConflict))
    );

    let mut ids = Vec::new();
    for (mode, text) in [
        (MessageMode::FollowUp, "turn first"),
        (MessageMode::Steer, "step first"),
        (MessageMode::FollowUp, "turn second"),
        (MessageMode::Steer, "step second"),
    ] {
        let mut message = input(text);
        message.mode = mode;
        ids.push(message.message_id.clone());
        session
            .send(BindingExpectation::Current {}, message, options(2000))
            .await
            .unwrap();
    }
    let list = session.inputs(options(2000)).await.unwrap();
    assert_eq!(
        list.next_step
            .iter()
            .map(|entry| &entry.input.message_id)
            .collect::<Vec<_>>(),
        vec![&ids[1], &ids[3]]
    );
    assert_eq!(
        list.next_turn
            .iter()
            .map(|entry| &entry.input.message_id)
            .collect::<Vec<_>>(),
        vec![&ids[0], &ids[2]]
    );
    assert!(
        list.next_step
            .iter()
            .chain(&list.next_turn)
            .all(|entry| entry.source == MessageSource::User {})
    );
    assert_eq!(
        reader
            .session(session.target())
            .inputs(options(2000))
            .await
            .unwrap(),
        list
    );
    let stale = session
        .remove_input(
            BindingExpectation::Current {},
            op_id(),
            ids[1].clone(),
            Some(list.controller_revision.saturating_sub(1)),
            options(2000),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(stale, CallError::Business(f) if f.kind() == Some(FaultKind::SessionInputInvalid))
    );
    assert_eq!(session.inputs(options(2000)).await.unwrap(), list);
    let duplicate = OperationId::new().unwrap();
    let removed = session
        .remove_input(
            BindingExpectation::Current {},
            duplicate.clone(),
            ids[1].clone(),
            Some(list.controller_revision),
            options(2000),
        )
        .await
        .unwrap();
    assert_eq!(removed.result.queue, InputQueue::NextStep);
    assert_eq!(removed.result.order, list.next_step[0].order);
    let later = input("later unrelated");
    let later_id = later.message_id.clone();
    session
        .send(BindingExpectation::Current {}, later, options(2000))
        .await
        .unwrap();
    session
        .remove_input(
            BindingExpectation::Current {},
            duplicate,
            ids[2].clone(),
            None,
            options(2000),
        )
        .await
        .unwrap();
    let remaining = session.inputs(options(2000)).await.unwrap();
    assert_eq!(
        remaining
            .next_turn
            .iter()
            .map(|entry| &entry.input.message_id)
            .collect::<Vec<_>>(),
        vec![&ids[0], &later_id]
    );
    assert_eq!(remaining.next_step[0].input.message_id, ids[3]);
    let missing = session
        .remove_input(
            BindingExpectation::Current {},
            op_id(),
            ids[1].clone(),
            None,
            options(2000),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(missing, CallError::Business(f) if f.kind() == Some(FaultKind::SessionInputNotFound))
    );

    client
        .stop_agent(
            AgentStopRequest {
                target: agent.clone(),
                operation_id: op_id(),
            },
            options(2000),
        )
        .await
        .unwrap();
    let started = client
        .start_agent(
            AgentStartRequest {
                target: agent.clone(),
                operation_id: op_id(),
            },
            options(2000),
        )
        .await
        .unwrap();
    assert_eq!(started.result.lifecycle, AgentStartLifecycle::Active);
    let state = session.state(options(2000)).await.unwrap();
    assert!(state.data.pause_reasons.contains(&PauseReason::Explicit));
    assert!(state.data.active_turn_id.is_none());
    assert_eq!(
        session.inputs(options(2000)).await.unwrap().next_turn,
        remaining.next_turn
    );
    for denied in [
        reader
            .update_agent(change_agent(agent.clone(), "denied", 1), options(2000))
            .await
            .map(|_| ()),
        reader
            .start_agent(
                AgentStartRequest {
                    target: agent.clone(),
                    operation_id: op_id(),
                },
                options(2000),
            )
            .await
            .map(|_| ()),
        reader
            .session(session.target())
            .update(
                BindingExpectation::Current {},
                op_id(),
                2,
                change_session(NullablePatch::Clear, "Session-only role"),
                options(2000),
            )
            .await
            .map(|_| ()),
        reader
            .session(session.target())
            .remove_input(
                BindingExpectation::Current {},
                op_id(),
                ids[0].clone(),
                None,
                options(2000),
            )
            .await
            .map(|_| ()),
    ] {
        assert!(
            matches!(denied.unwrap_err(), CallError::Business(f) if f.kind() == Some(FaultKind::HostAccessReadOnly))
        );
    }
    client.close();
    reader.close();
}

#[tokio::test]
async fn typed_controls_use_real_owners() {
    let (host, _) = fixture();
    let client = HostClient::in_process(host.clone()).unwrap();
    let reader = HostClient::in_process(host).unwrap();
    exercise(client, reader).await;
}

#[tokio::test]
async fn os_pipe_stdio_controls_use_same_owners() {
    let (host, _) = fixture();
    let (client, server) = stdio_pipes(host.clone()).await;
    let reader = HostClient::in_process(host).unwrap();
    exercise(client, reader).await;
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_wss_controls_use_same_owners() {
    let (host, _) = fixture();
    let server = wss_common::Server::start(host.clone()).await;
    let client = server.client(wss_common::FIRST).await.unwrap();
    let reader = HostClient::in_process(host).unwrap();
    exercise(client, reader).await;
}

#[tokio::test]
async fn stdio_reconcile_retirement_and_remote_resets_require_operation_rights() {
    let (host, _) = fixture();
    let operator = HostClient::in_process(host.clone()).unwrap();
    let source = create(&operator).await;
    let (reader, server) = stdio(host).await;
    let session = reader.session(source.session_id());
    let binding = BindingExpectation::Current {};
    for error in [
        session
            .reconcile(
                reader.initial_info().host_incarnation.clone(),
                op_id(),
                op_id(),
                options(2000),
            )
            .await
            .unwrap_err(),
        session
            .retire_team_scope(binding, op_id(), true, options(2000))
            .await
            .unwrap_err(),
        session
            .update(
                binding,
                op_id(),
                0,
                SessionUpdateChanges {
                    reset_remote: true,
                    ..Default::default()
                },
                options(2000),
            )
            .await
            .unwrap_err(),
        session
            .tree_select(
                SessionTreeSelectRequest {
                    binding,
                    reset_remote: true,
                    turn_id: None,
                    edit_prompt: false,
                },
                options(2000),
            )
            .await
            .unwrap_err(),
    ] {
        assert!(
            matches!(error, CallError::Business(f) if f.kind() == Some(FaultKind::HostAccessReadOnly))
        );
    }
    reader.close();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn raw_rpc_metadata_rejects_unknown_fields() {
    let (host, _) = fixture();
    let (mut peer, server) = raw(host);
    peer.initialize().await;
    let agent = peer
        .request(json!(1), "agent.create", value(create_request()))
        .await;
    let target =
        json!({"host_id":agent["result"]["host_id"],"agent_id":agent["result"]["agent_id"]});
    let response = peer.request(json!(3),"agent.update",json!({"target":target,"operation_id":OperationId::new().unwrap(),"expected_config_revision":0,"changes":{"config":{"mode":"memory"}}})).await;
    assert_eq!(response["error"]["code"], -32602);
    server.abort();
}

fn arm(resources: &FixtureResources) -> Arc<ValidationGate> {
    let gate = ValidationGate::new();
    *resources.gate.lock().unwrap() = Some((
        resources.validate_calls.load(Ordering::SeqCst) + 1,
        gate.clone(),
    ));
    gate
}
async fn entered(semaphore: &Semaphore) {
    tokio::time::timeout(Duration::from_secs(5), semaphore.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn message_revision_does_not_conflict_but_real_config_revision_does_for_both_owners() {
    let (host, resources) = fixture();
    let client = HostClient::in_process(host).unwrap();
    let session = create(&client).await;
    session
        .pause(BindingExpectation::Current {}, op_id(), options(2000))
        .await
        .unwrap();
    let gate = arm(&resources);
    let child = session.clone();
    let task = tokio::spawn(async move {
        child
            .update(
                BindingExpectation::Current {},
                op_id(),
                0,
                change_session(NullablePatch::Unchanged, "first"),
                options(10000),
            )
            .await
    });
    entered(&gate.entered).await;
    session
        .send(
            BindingExpectation::Current {},
            input("ordinary revision"),
            options(2000),
        )
        .await
        .unwrap();
    gate.release();
    assert_eq!(
        task.await.unwrap().unwrap().result,
        MetadataUpdateResult::Committed { config_revision: 1 }
    );
    let gate = arm(&resources);
    let child = session.clone();
    let task = tokio::spawn(async move {
        child
            .update(
                BindingExpectation::Current {},
                op_id(),
                1,
                change_session(NullablePatch::Unchanged, "loser"),
                options(10000),
            )
            .await
    });
    entered(&gate.entered).await;
    session
        .update(
            BindingExpectation::Current {},
            op_id(),
            1,
            change_session(NullablePatch::Unchanged, "winner"),
            options(2000),
        )
        .await
        .unwrap();
    gate.release();
    assert!(
        matches!(task.await.unwrap().unwrap_err(), CallError::Business(f) if f.kind() == Some(FaultKind::SessionConfigConflict))
    );
    assert_eq!(
        session.info(options(2000)).await.unwrap().config.role.name,
        "winner"
    );
    let agent = agent_target(&client, &session).await;
    let gate = arm(&resources);
    let child = client.clone();
    let target = agent.clone();
    let task = tokio::spawn(async move {
        child
            .update_agent(change_agent(target, "loser", 0), options(10000))
            .await
    });
    entered(&gate.entered).await;
    client
        .update_agent(change_agent(agent.clone(), "winner", 0), options(2000))
        .await
        .unwrap();
    gate.release();
    assert!(
        matches!(task.await.unwrap().unwrap_err(), CallError::Business(f) if f.kind() == Some(FaultKind::AgentConfigConflict))
    );
    assert_eq!(
        client.agent(agent, options(2000)).await.unwrap().info.name,
        "winner"
    );
    client.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_external_authority_is_rechecked_after_preparation_at_each_owner() {
    for agent_control in [false, true] {
        let (host, resources) = fixture();
        let client = HostClient::in_process(host.clone()).unwrap();
        let session = create(&client).await;
        let target = session.target();
        let agent = agent_target(&client, &session).await;
        let gate = arm(&resources);
        let child = client.clone();
        let child_session = session.clone();
        let child_agent = agent.clone();
        let task = tokio::spawn(async move {
            if agent_control {
                child
                    .update_agent(change_agent(child_agent, "stale", 0), options(10000))
                    .await
                    .map(|_| ())
            } else {
                child_session
                    .update(
                        BindingExpectation::Current {},
                        op_id(),
                        0,
                        change_session(NullablePatch::Unchanged, "stale"),
                        options(10000),
                    )
                    .await
                    .map(|_| ())
            }
        });
        entered(&gate.entered).await;
        client.close();
        let replacement = HostClient::in_process(host).unwrap();
        assert!(replacement.initial_info().can_operate);
        gate.release();
        assert!(
            matches!(task.await.unwrap().unwrap_err(), CallError::Business(f) if f.kind() == Some(FaultKind::HostAccessInvalid))
        );
        assert_eq!(
            replacement
                .agent(agent, options(2000))
                .await
                .unwrap()
                .info
                .config_revision,
            0
        );
        assert_eq!(
            replacement
                .session(target)
                .info(options(2000))
                .await
                .unwrap()
                .config_revision,
            0
        );
        replacement.close();
    }
}

struct PrepareGate {
    inner: Arc<FixtureResources>,
    entered: Semaphore,
    release: Semaphore,
    first: AtomicBool,
}
impl ResourceResolver for PrepareGate {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.inner.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            if self.first.swap(false, Ordering::SeqCst) {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
            }
            self.inner.resolve(config).await
        })
    }
}
#[tokio::test]
async fn input_remove_wins_before_binding_and_loses_after_binding_without_clearing_later_input() {
    let (_, resources) = fixture();
    let gate = Arc::new(PrepareGate {
        inner: resources.clone(),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
        first: AtomicBool::new(true),
    });
    let host = Host::memory(gate.clone()).unwrap();
    let client = HostClient::in_process(host).unwrap();
    let session = create(&client).await;
    let first = input("remove during preparation");
    let first_id = first.message_id.clone();
    session
        .send(BindingExpectation::Current {}, first, options(2000))
        .await
        .unwrap();
    entered(&gate.entered).await;
    let listed = session.inputs(options(2000)).await.unwrap();
    assert_eq!(listed.next_turn[0].input.message_id, first_id);
    session
        .remove_input(
            BindingExpectation::Current {},
            op_id(),
            first_id.clone(),
            Some(listed.controller_revision),
            options(2000),
        )
        .await
        .unwrap();
    let later = input("later binds");
    let later_id = later.message_id.clone();
    session
        .send(BindingExpectation::Current {}, later, options(2000))
        .await
        .unwrap();
    gate.release.add_permits(1);
    entered(&resources.model.started).await;
    let turn = running(&session).await;
    assert!(
        session
            .inputs(options(2000))
            .await
            .unwrap()
            .next_turn
            .is_empty()
    );
    let err = session
        .remove_input(
            BindingExpectation::Current {},
            op_id(),
            later_id,
            None,
            options(2000),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, CallError::Business(f) if f.kind() == Some(FaultKind::SessionInputAlreadyBound))
    );
    let future = input("unrelated next turn");
    let future_id = future.message_id.clone();
    session
        .send(BindingExpectation::Current {}, future, options(2000))
        .await
        .unwrap();
    let missing = session
        .remove_input(
            BindingExpectation::Current {},
            op_id(),
            first_id,
            None,
            options(2000),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(missing, CallError::Business(f) if f.kind() == Some(FaultKind::SessionInputNotFound))
    );
    assert_eq!(
        session.inputs(options(2000)).await.unwrap().next_turn[0]
            .input
            .message_id,
        future_id
    );
    let mut steer = input("remove before continuation");
    steer.mode = MessageMode::Steer;
    let steer_id = steer.message_id.clone();
    session
        .send(BindingExpectation::Current {}, steer, options(2000))
        .await
        .unwrap();
    session
        .remove_input(
            BindingExpectation::Current {},
            op_id(),
            steer_id,
            None,
            options(2000),
        )
        .await
        .unwrap();
    session
        .pause(BindingExpectation::Current {}, op_id(), options(2000))
        .await
        .unwrap();
    resources.model.finish.add_permits(1);
    wait_turn(&session, &turn, options(3000)).await.unwrap();
    assert_eq!(
        session.inputs(options(2000)).await.unwrap().next_turn[0]
            .input
            .message_id,
        future_id
    );
    client.close();
}

struct VersionResources {
    old: Arc<FixtureResources>,
    new: Arc<FixtureResources>,
    resolved: Mutex<Vec<SessionConfig>>,
}
impl ResourceResolver for VersionResources {
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        self.old.validate(config)
    }
    fn resolve<'a>(&'a self, config: &'a SessionConfig) -> ResourceFuture<'a> {
        Box::pin(async move {
            self.resolved.lock().unwrap().push(config.clone());
            if config.role.name == "new binding" {
                self.new.resolve(config).await
            } else {
                self.old.resolve(config).await
            }
        })
    }
}
#[tokio::test]
async fn active_turn_and_continuation_keep_actual_old_resources_next_turn_uses_committed_config() {
    let (_, old) = fixture();
    let (_, new) = fixture();
    let resources = Arc::new(VersionResources {
        old: old.clone(),
        new: new.clone(),
        resolved: Mutex::new(Vec::new()),
    });
    let host = Host::memory(resources.clone()).unwrap();
    let client = HostClient::in_process(host).unwrap();
    let session = create(&client).await;
    session
        .send(
            BindingExpectation::Current {},
            input("first"),
            options(2000),
        )
        .await
        .unwrap();
    entered(&old.model.started).await;
    let turn = running(&session).await;
    session
        .update(
            BindingExpectation::Current {},
            op_id(),
            0,
            change_session(NullablePatch::Unchanged, "new binding"),
            options(2000),
        )
        .await
        .unwrap();
    let mut steer = input("same public Turn");
    steer.mode = MessageMode::Steer;
    let steer_id = steer.message_id.clone();
    session
        .send(BindingExpectation::Current {}, steer, options(2000))
        .await
        .unwrap();
    session
        .send(
            BindingExpectation::Current {},
            input("next public Turn"),
            options(2000),
        )
        .await
        .unwrap();
    old.model.finish.add_permits(1);
    entered(&old.model.started).await;
    assert_eq!(running(&session).await, turn);
    assert_eq!(new.model.calls.load(Ordering::SeqCst), 0);
    assert!(
        matches!(session.remove_input(BindingExpectation::Current {}, op_id(), steer_id, None, options(2000)).await.unwrap_err(), CallError::Business(f) if f.kind() == Some(FaultKind::SessionInputAlreadyBound))
    );
    old.model.finish.add_permits(1);
    let first_result = wait_turn(&session, &turn, options(3000)).await.unwrap();
    assert_eq!(first_result.info().unwrap().config_revision, 0);
    entered(&new.model.started).await;
    let next = running(&session).await;
    assert_eq!(old.model.calls.load(Ordering::SeqCst), 2);
    assert_eq!(new.model.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        resources
            .resolved
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.role.name.as_str())
            .collect::<Vec<_>>(),
        vec!["Assistant", "new binding"]
    );
    new.model.finish.add_permits(1);
    let next_result = wait_turn(&session, &next, options(3000)).await.unwrap();
    assert_eq!(next_result.info().unwrap().config_revision, 1);
    client.close();
}

async fn persistent() -> (
    tempfile::TempDir,
    Arc<Host>,
    HostClient,
    AgentRef,
    SessionClient,
    Arc<FixtureResources>,
) {
    let directory = tempfile::tempdir().unwrap();
    let (_, resources) = fixture();
    let host = Host::open_persistent(
        directory.path(),
        HostSettings {
            name: "public controls".into(),
        },
        resources.clone(),
    )
    .await
    .unwrap();
    let client = HostClient::in_process(host.clone()).unwrap();
    let mut create = create_request();
    create.mode = StorageMode::Persistent;
    let receipt = client.create_agent(create, options(5000)).await.unwrap();
    let agent = AgentRef {
        host_id: client.initial_info().host_id.clone(),
        agent_id: receipt.agent_id.unwrap(),
    };
    let session = client.session(receipt.session_id.unwrap());
    session
        .pause(BindingExpectation::Current {}, op_id(), options(2000))
        .await
        .unwrap();
    (directory, host, client, agent, session, resources)
}
fn paths(
    directory: &std::path::Path,
    agent: &AgentRef,
    session: &SessionClient,
) -> (PathBuf, PathBuf) {
    (
        directory
            .join("agents")
            .join(format!("{}.json", agent.agent_id)),
        directory
            .join("sessions")
            .join(session.target().session_id.as_str())
            .join("session.json"),
    )
}
fn read_json(path: &std::path::Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[tokio::test]
async fn failed_metadata_saves_keep_committed_config_and_return_error() {
    let (directory, _host, client, agent, session, _resources) = persistent().await;
    let (agent_path, session_path) = paths(directory.path(), &agent, &session);
    let original_agent = client
        .agent(agent.clone(), options(2000))
        .await
        .unwrap()
        .info;
    let original_session = session.info(options(2000)).await.unwrap();
    for path in [&agent_path, &session_path] {
        std::fs::rename(path, path.with_extension("original")).unwrap();
        std::fs::create_dir(path).unwrap();
    }
    let agent_err = client
        .update_agent(change_agent(agent.clone(), "saved Agent", 0), options(2000))
        .await
        .unwrap_err();
    assert!(matches!(agent_err, CallError::Business(_)));
    let session_err = session
        .update(
            BindingExpectation::Current {},
            op_id(),
            0,
            change_session(NullablePatch::Set("saved title".into()), "saved role"),
            options(2000),
        )
        .await
        .unwrap_err();
    assert!(matches!(session_err, CallError::Business(_)));

    let after = client
        .agent(agent.clone(), options(2000))
        .await
        .unwrap()
        .info;
    assert_eq!(after.config, original_agent.config);
    assert_eq!(after.name, original_agent.name);
    assert_eq!(after.config_revision, 0);
    let after = session.info(options(2000)).await.unwrap();
    assert_eq!(after.config, original_session.config);
    assert_eq!(after.title, original_session.title);
    assert_eq!(after.config_revision, 0);
    assert_eq!(
        read_json(&agent_path.with_extension("original"))["data"]["config_revision"],
        0
    );
    assert_eq!(
        read_json(&session_path.with_extension("original"))["data"]["config_revision"],
        0
    );

    for path in [&agent_path, &session_path] {
        std::fs::remove_dir(path).unwrap();
        std::fs::rename(path.with_extension("original"), path).unwrap();
    }
    let agent_receipt = client
        .update_agent(change_agent(agent.clone(), "saved Agent", 0), options(2000))
        .await
        .unwrap();
    assert_eq!(
        agent_receipt.result,
        MetadataUpdateResult::Committed { config_revision: 1 }
    );
    let session_receipt = session
        .update(
            BindingExpectation::Current {},
            op_id(),
            0,
            change_session(NullablePatch::Set("saved title".into()), "saved role"),
            options(2000),
        )
        .await
        .unwrap();
    assert_eq!(
        session_receipt.result,
        MetadataUpdateResult::Committed { config_revision: 1 }
    );
    client.close();
}

async fn update_wait_budget(agent: bool) {
    let (host, resources) = fixture();
    let client = HostClient::in_process(host).unwrap();
    let session = create(&client).await;
    let target = agent_target(&client, &session).await;
    let gate = arm(&resources);
    let released = Arc::new(AtomicBool::new(false));
    let release_flag = released.clone();
    let (returned, waiting) = std::sync::mpsc::channel();
    let release = std::thread::spawn(move || {
        let _ = waiting.recv_timeout(Duration::from_millis(500));
        release_flag.store(true, Ordering::SeqCst);
        gate.release();
    });
    let result = if agent {
        client
            .update_agent(
                AgentUpdateRequest {
                    target: target.clone(),
                    operation_id: op_id(),
                    expected_config_revision: 0,
                    changes: AgentUpdateChanges {
                        name: Some("must not commit".into()),
                        config: Default::default(),
                    },
                },
                options(25),
            )
            .await
            .map(|_| ())
    } else {
        session
            .update(
                BindingExpectation::Current {},
                op_id(),
                0,
                SessionUpdateChanges {
                    reset_remote: false,
                    title: NullablePatch::Set("must not commit".into()),
                    config: Default::default(),
                },
                options(25),
            )
            .await
            .map(|_| ())
    };
    let prompt = !released.load(Ordering::SeqCst);
    let _ = returned.send(());
    release.join().unwrap();
    assert!(
        prompt,
        "call deadline must return while pure validation remains gated"
    );
    assert_eq!(
        result.unwrap_err(),
        CallError::WaitTimeout {
            wait_timeout_ms: 25
        }
    );
    assert_eq!(
        session.info(options(2000)).await.unwrap().config_revision,
        0
    );
    assert_eq!(
        client
            .agent(target, options(2000))
            .await
            .unwrap()
            .info
            .config_revision,
        0
    );
    client.close();
}

#[tokio::test]
async fn single_thread_agent_and_session_update_waits_end_before_unaccepted_validation() {
    update_wait_budget(true).await;
    update_wait_budget(false).await;
}
