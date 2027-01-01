//! Delegation through real Host owners and the typed/stdio clients.
use crate::{
    app_support,
    app_tool_support::{Provider, answer, bindings, tool},
    common::{self, input, op_id},
    diagnostic_support::{options, stop},
    observation_common::{next, request, scope},
    wait_budget::delayed_peer,
};
use minicore_host::{HostClient, SessionClient, default_host_builder};
use minicore_host_core::{
    Host, ObservationEvent, ResourceFuture, ResourceResolver, StateEvent,
    runtime_resources::HostCredentials,
};
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path, sync::Arc, sync::atomic::Ordering};

const CURRENT: BindingExpectation = BindingExpectation::Current {};

fn found(status: DelegationLookupStatus) -> DelegationSnapshot {
    let DelegationLookupStatus::Found { delegation } = status else {
        panic!("expected a retained delegation")
    };
    *delegation
}

async fn open(root: &Path, provider: &Provider) -> Arc<Host> {
    let mut config = app_support::config(Some(provider.endpoint.clone()), false);
    config.tools = bindings(&["agent"]);
    let mut alternate = config.models[0].clone();
    alternate.model = "fixture/alternate".parse().unwrap();
    alternate.provider_model = "alternate-upstream".into();
    alternate
        .supported_reasoning
        .push(ReasoningPreference::High);
    config.models.push(alternate);
    Host::open_configured(root, config, |config| async move {
        default_host_builder()?
            .prepare_with_credentials(
                config,
                HostCredentials {
                    provider_keys: [(
                        "fixture".into(),
                        SecretApiKey::new(app_support::MODEL_KEY).unwrap(),
                    )]
                    .into(),
                    remote_access_key: None,
                },
            )
            .await
    })
    .await
    .unwrap()
}

async fn persistent(client: &HostClient, name: &str) -> SessionClient {
    let mut create: AgentCreate = serde_json::from_value(app_support::agent_request()).unwrap();
    create.name = name.into();
    create.config.session_defaults.tools = bindings(&["agent"]);
    create.config.session_defaults.execution.approval = ApprovalMode::Auto;
    let receipt = client.create_agent(create, options()).await.unwrap();
    client.session(receipt.session_id.unwrap())
}

#[tokio::test]
async fn stdio_delegate_uses_one_turn_selection_and_preserves_the_persistent_session() {
    let root = tempfile::tempdir().unwrap();
    let mut provider = Provider::start().await;
    let host = open(root.path(), &provider).await;
    let (client, server) = common::stdio(host.clone()).await;
    let session = persistent(&client, "native").await;
    let original = session.info(options()).await.unwrap();
    let operation_id = op_id();
    let task = MessageId::new().unwrap();
    let selection: ModelRef = "fixture/alternate".parse().unwrap();
    session.pause(CURRENT, op_id(), options()).await.unwrap();
    let receipt = session
        .delegate_request(
            SessionDelegateRequest {
                target: session.target(),
                binding: CURRENT,
                operation_id: operation_id.clone(),
                message_id: Some(task.clone()),
                text: "first delegated Turn".into(),
                model: Some(selection.clone()),
                reasoning: Some(ReasoningPreference::High),
                allow_delegation: None,
            },
            options(),
        )
        .await
        .unwrap();
    assert_eq!(receipt.operation_id, operation_id);
    assert_eq!(receipt.result.task_message_id, task);
    assert_eq!(receipt.result.accepted.queue, InputQueue::NextTurn);
    let queued = receipt.result.snapshot;
    assert_eq!(queued.execution, DelegationExecutionStatus::Queued {});
    assert!(queued.caller.is_none() && queued.origin.is_none());
    assert!(queued.parent_task_message_id.is_none());
    assert!(queued.to_association().is_none());
    assert_eq!(queued.delivery, DelegationDeliveryStatus::NotApplicable {});
    assert_eq!(
        session.inputs(options()).await.unwrap().next_turn[0]
            .delegation_task_id
            .as_ref(),
        Some(&task)
    );
    let list = session.delegations(options()).await.unwrap();
    assert_eq!(list.incoming.as_slice(), std::slice::from_ref(&queued));
    assert!(list.outgoing.is_empty() && list.lookup.is_none());
    for target in [None, Some(session.target())] {
        for (task_message_id, operation_id) in [
            (None, Some(operation_id.clone())),
            (Some(task.clone()), None),
        ] {
            let query = SessionDelegationsRequest {
                target: target.clone(),
                task_message_id,
                operation_id,
            };
            let result = client.session_delegations(query, options()).await.unwrap();
            assert_eq!(found(result.lookup.unwrap()), queued);
        }
    }
    assert_eq!(
        session.wait_idle(options()).await.unwrap().data.status,
        SessionStatus::Paused
    );
    session.resume(CURRENT, op_id(), options()).await.unwrap();
    let first = provider.request().await;
    assert_eq!(first.body["model"], "alternate-upstream");
    assert_eq!(first.body["reasoning_effort"], "high");
    let second = session
        .delegate(CURRENT, op_id(), "another task", None, None, options())
        .await
        .unwrap();
    assert_eq!(
        second.result.snapshot.execution,
        DelegationExecutionStatus::Queued {}
    );
    first.answer(answer("first answer"));
    let done = found(
        client
            .wait_delegation(task, Some(session.target()), options())
            .await
            .unwrap(),
    );
    assert!(done.revision > queued.revision);
    assert_eq!(done.execution.outcome(), Some(TurnOutcome::Completed));
    assert_eq!(done.delivery, DelegationDeliveryStatus::NotApplicable {});
    let turn = done.execution.turn_id().unwrap();
    let result = session.turn_result(turn.clone(), options()).await.unwrap();
    assert_eq!(result.config().unwrap().model, selection);
    assert_eq!(
        result.config().unwrap().reasoning,
        ReasoningPreference::High
    );
    let next_request = provider.request().await;
    assert_eq!(next_request.body["model"], "local-http-fixture");
    assert!(next_request.body.get("reasoning_effort").is_none());
    next_request.answer(answer("second answer"));
    let next_task = found(
        client
            .wait_delegation(second.result.task_message_id, None, options())
            .await
            .unwrap(),
    );
    assert_ne!(turn, next_task.execution.turn_id().unwrap());
    let idle = session.wait_idle(options()).await.unwrap();
    assert_eq!(idle.data.status, SessionStatus::Idle);
    assert_eq!(idle.data.last_outcome, Some(TurnOutcome::Completed));
    let anchored = session
        .history(
            HistoryReadRequest {
                anchor_turn_id: Some(turn.clone()),
                direction: HistoryDirection::Backward,
                cursor: None,
                limit: 1,
            },
            options(),
        )
        .await
        .unwrap();
    assert_eq!(anchored.data.items[0].turn_id.as_ref(), Some(turn));
    assert_eq!(
        session.info(options()).await.unwrap().config,
        original.config
    );
    let mut events = client
        .subscribe(
            request(scope(&session.target()), &[EventCategory::State]),
            options(),
        )
        .await
        .unwrap();
    session.close(CURRENT, op_id(), options()).await.unwrap();
    loop {
        if let ObservationEvent::State(StateEvent::Session { data, .. }) = next(&mut events).await
            && data.lifecycle == SessionLifecycle::Closed
        {
            break;
        }
    }
    assert_eq!(
        session.wait_idle(options()).await.unwrap().data.status,
        SessionStatus::Closed
    );
    drop(events);
    client.close();
    server.await.unwrap().unwrap();
    stop(&host).await;
    let path = root
        .path()
        .join("sessions")
        .join(session.session_id().as_str())
        .join("session.json");
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(saved["data"]["effective_config"], json!(original.config));
    assert_eq!(saved["data"]["config_revision"], original.config_revision);
}

/// The driver boundary is admitted for configuration only; an override must
/// fail at the Session owner before any external execution can be prepared.
struct ExternalDriverFixture;
impl ResourceResolver for ExternalDriverFixture {
    fn ensure_driver(&self, source: &AgentSource) -> Result<(), Fault> {
        assert_eq!(source.as_str(), "acp-fixture");
        Ok(())
    }
    fn validate(&self, config: &SessionConfig) -> Result<(), Fault> {
        assert!(config.source.is_external());
        Ok(())
    }
    fn resolve<'a>(&'a self, _: &'a SessionConfig) -> ResourceFuture<'a> {
        panic!("rejected overrides must never dispatch")
    }
}

#[tokio::test]
async fn external_target_refuses_overrides_before_acceptance() {
    let host = Host::memory(Arc::new(ExternalDriverFixture)).unwrap();
    let client = HostClient::in_process(host.clone()).unwrap();
    let mut create = common::create_request();
    create.config.source = AgentSource::External("acp-fixture".parse().unwrap());
    let receipt = client.create_agent(create, options()).await.unwrap();
    let session = client.session(receipt.session_id.unwrap());
    for (model, reasoning) in [
        (Some("fixture/model".parse().unwrap()), None),
        (None, Some(ReasoningPreference::High)),
    ] {
        let err = session
            .delegate(CURRENT, op_id(), "external", model, reasoning, options())
            .await
            .unwrap_err();
        assert!(
            matches!(err, CallError::Business(f) if f.kind() == Some(FaultKind::SessionConfigInvalid))
        );
    }
    assert!(
        session
            .delegations(options())
            .await
            .unwrap()
            .incoming
            .is_empty()
    );
    assert!(
        session
            .inputs(options())
            .await
            .unwrap()
            .next_turn
            .is_empty()
    );
    stop(&host).await;
}

#[tokio::test]
async fn wait_idle_preserves_the_block_and_unconsumed_input() {
    let (host, resources) = common::fixture();
    let client = HostClient::in_process(host).unwrap();
    let session = common::create(&client).await;
    resources.resolve_failure.store(true, Ordering::SeqCst);
    let message = input("still queued");
    session
        .send(CURRENT, message.clone(), options())
        .await
        .unwrap();
    let snapshot = session.wait_idle(options()).await.unwrap();
    assert_eq!(snapshot.data.status, SessionStatus::Blocked);
    assert_eq!(
        snapshot.data.block_reason.unwrap().fault.unwrap().kind(),
        Some(FaultKind::SessionResourceMissing)
    );
    assert_eq!(snapshot.data.next_turn[0].message_id, message.message_id);
    session.close(CURRENT, op_id(), options()).await.unwrap();
}

#[tokio::test]
async fn wait_timeout_does_not_cancel_or_resubmit_a_queued_delegation() {
    let (host, _) = common::fixture();
    let client = HostClient::in_process(host.clone()).unwrap();
    let session = common::create(&client).await;
    session.pause(CURRENT, op_id(), options()).await.unwrap();
    let task = session
        .delegate(CURRENT, op_id(), "queued", None, None, options())
        .await
        .unwrap()
        .result
        .task_message_id;
    tokio::time::pause();
    let wait = client.wait_delegation(task.clone(), None, common::options(250));
    tokio::pin!(wait);
    assert!(futures_util::poll!(&mut wait).is_pending());
    tokio::time::advance(std::time::Duration::from_millis(251)).await;
    assert_eq!(
        wait.await.unwrap_err(),
        CallError::WaitTimeout {
            wait_timeout_ms: 250
        }
    );
    tokio::time::resume();
    let queue = session.inputs(options()).await.unwrap().next_turn;
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].input.message_id, task);
    session
        .remove_input(CURRENT, op_id(), task.clone(), None, options())
        .await
        .unwrap();
    let terminal = found(client.wait_delegation(task, None, options()).await.unwrap());
    assert_eq!(
        terminal.execution,
        DelegationExecutionStatus::NotExecuted {}
    );
    assert!(terminal.fault.is_some());
    stop(&host).await;
}

#[tokio::test]
async fn wait_rejects_stale_events_and_recovers_a_missed_terminal_snapshot() {
    let (host, resources) = common::fixture();
    let owner = HostClient::in_process(host.clone()).unwrap();
    let session = common::create(&owner).await;
    let accepted = session
        .delegate(CURRENT, op_id(), "held task", None, None, options())
        .await
        .unwrap();
    let task = accepted.result.task_message_id;
    tokio::time::timeout(app_support::WAIT, resources.model.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let turn = common::running(&session).await;
    let query = SessionDelegationsRequest {
        target: None,
        task_message_id: Some(task.clone()),
        operation_id: None,
    };
    let (client, mut peer) = delayed_peer(owner.initial_info().clone()).await;
    let wait = tokio::spawn(async move { client.wait_delegation(task, None, options()).await });
    // Forward actual Host subscriptions and snapshots, controlling only the
    // transport ordering and a reported gap between the two reads.
    for round in 0..2 {
        let subscribe = peer.read().await;
        assert_eq!(subscribe["method"], "events.subscribe");
        let req: SubscribeRequest = serde_json::from_value(subscribe["params"].clone()).unwrap();
        assert_eq!(req.categories, BTreeSet::from([EventCategory::State]));
        assert_eq!(
            req.scope,
            SubscriptionScope::Host {
                host_id: owner.initial_info().host_id.clone()
            }
        );
        let stream = owner.subscribe(req, options()).await.unwrap();
        let id = &stream.result().subscription_id;
        peer.write(json!({"jsonrpc":"2.0", "id":subscribe["id"], "result":stream.result()}))
            .await;
        let lookup = peer.read().await;
        assert_eq!(lookup["method"], "session.delegations");
        assert_eq!(lookup["params"], json!(query));
        let reply = owner
            .session_delegations(query.clone(), options())
            .await
            .unwrap();
        peer.write(json!({"jsonrpc":"2.0", "id":lookup["id"], "result":reply}))
            .await;
        if round == 0 {
            let mut stale = found(reply.lookup.unwrap());
            assert_eq!(stale.execution.turn_id(), Some(&turn));
            stale.execution = DelegationExecutionStatus::Cancelled {
                turn_id: turn.clone(),
            };
            stale.revision -= 1;
            peer.write(json!({"jsonrpc":"2.0", "method":"events.push", "params":{
                "subscription_id":id, "event":StateEvent::Delegation(Box::new(stale))
            }}))
            .await;
            resources.model.finish.add_permits(1);
            assert_eq!(
                session
                    .wait_idle(options())
                    .await
                    .unwrap()
                    .data
                    .last_outcome,
                Some(TurnOutcome::Completed)
            );
            let gap = Fault::new(FaultKind::HostObservationResyncRequired, "transport gap");
            peer.write(
                json!({"jsonrpc":"2.0", "method":"events.resync_required", "params":{
                    "subscription_id":id, "fault":gap
                }}),
            )
            .await;
            let end = peer.read().await;
            assert_eq!(end["method"], "events.unsubscribe");
            assert_eq!(end["params"]["subscription_id"], json!(id));
        }
    }
    let done = found(wait.await.unwrap().unwrap());
    assert_eq!(
        done.execution,
        DelegationExecutionStatus::Completed { turn_id: turn }
    );
    assert_eq!(done.delivery, DelegationDeliveryStatus::NotApplicable {});
    stop(&host).await;
}

#[tokio::test]
async fn independently_created_sessions_can_delegate_and_send_by_id_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let mut provider = Provider::start().await;
    let mut saved = None;
    for round in 0..2 {
        let host = open(root.path(), &provider).await;
        let client = HostClient::in_process(host.clone()).unwrap();
        let (a, b) = match saved.take() {
            None => (
                persistent(&client, "fixed A").await,
                persistent(&client, "fixed B").await,
            ),
            Some((a, b, incarnation, task)) => {
                assert_ne!(client.initial_info().host_incarnation, incarnation);
                assert_eq!(
                    client.wait_delegation(task, None, options()).await.unwrap(),
                    DelegationLookupStatus::NotRetained {}
                );
                (client.session(a), client.session(b))
            }
        };
        let (sender, receiver) = if round == 0 { (&a, &b) } else { (&b, &a) };
        for session in [&a, &b] {
            let info = session.info(options()).await.unwrap();
            assert!(info.origin.is_user());
            assert!(info.created_by_session_id.is_none());
            assert_eq!(info.mode, StorageMode::Persistent);
        }
        receiver.pause(CURRENT, op_id(), options()).await.unwrap();
        sender
            .send(CURRENT, input("coordinate"), options())
            .await
            .unwrap();
        let delegate = format!("delegate_{round}");
        let send = format!("send_{round}");
        let inspect = format!("inspect_{round}");
        provider.request().await.answer(tool(
            &inspect,
            "agent",
            json!({"action":"inspect", "target":"overview"}),
        ));
        let request = provider.request().await;
        let overview = request.tool_result(&inspect);
        assert_eq!(
            overview["session"]["session_id"],
            json!(sender.session_id())
        );
        assert_eq!(overview["outgoing"], json!([]));
        request.answer(tool(
            &delegate,
            "agent",
            json!({
                "action":"delegate", "target":receiver.session_id(), "text":"one delegated turn"
            }),
        ));
        let request = provider.request().await;
        let task: MessageId =
            serde_json::from_value(request.tool_result(&delegate)["task_message_id"].clone())
                .unwrap();
        request.answer(tool(&send, "agent", json!({
            "action":"send", "target":receiver.session_id(), "text":"ordinary message", "mode":"follow_up"
        })));
        let request = provider.request().await;
        assert_eq!(
            request.tool_result(&send)["session_id"],
            json!(receiver.session_id())
        );
        request.answer(answer("dispatched"));
        let idle = sender.wait_idle(options()).await.unwrap();
        assert_eq!(idle.data.status, SessionStatus::Idle);
        let outgoing = sender.delegations(options()).await.unwrap().outgoing;
        assert_eq!(outgoing.len(), 1);
        assert_eq!(outgoing[0].task_message_id, task);
        assert_eq!(
            &outgoing[0].caller.as_ref().unwrap().session_id,
            sender.session_id()
        );
        assert_eq!(
            outgoing,
            receiver.delegations(options()).await.unwrap().incoming
        );
        let queue = receiver.inputs(options()).await.unwrap().agent_next_turn;
        assert_eq!(queue.len(), 2);
        assert_eq!(queue[0].delegation_task_id.as_ref(), Some(&task));
        assert_eq!(queue[1].input.text, "ordinary message");
        assert!(queue[1].delegation_task_id.is_none());
        sender.pause(CURRENT, op_id(), options()).await.unwrap();
        receiver.resume(CURRENT, op_id(), options()).await.unwrap();
        let first = provider.request().await;
        let wait = client.wait_delegation(task.clone(), Some(sender.target()), options());
        tokio::pin!(wait);
        assert!(futures_util::poll!(&mut wait).is_pending());
        first.answer(answer("task complete"));
        let terminal = found(wait.await.unwrap());
        assert_eq!(terminal.execution.outcome(), Some(TurnOutcome::Completed));
        assert_eq!(terminal.delivery, DelegationDeliveryStatus::Pending {});
        provider.request().await.answer(answer("ordinary response"));
        let idle = receiver.wait_idle(options()).await.unwrap();
        assert_ne!(
            idle.data.last_result.as_ref().unwrap().turn_id,
            *terminal.execution.turn_id().unwrap()
        );
        let settled = found(
            client
                .wait_delegation(task.clone(), None, options())
                .await
                .unwrap(),
        );
        assert!(settled.revision > terminal.revision);
        let association = settled.to_association().unwrap();
        let DelegationDeliveryStatus::Accepted { message_id } = settled.delivery else {
            panic!("handoff not accepted")
        };
        let handoffs = sender.inputs(options()).await.unwrap().agent_next_turn;
        assert_eq!(handoffs.len(), 1);
        assert_eq!(handoffs[0].input.message_id, message_id);
        assert_eq!(handoffs[0].delegations, [association]);
        assert_eq!(handoffs[0].input.in_reply_to.as_ref(), Some(&task));
        assert!(handoffs[0].input.text.contains("task complete"));
        sender.resume(CURRENT, op_id(), options()).await.unwrap();
        provider.request().await.answer(answer("handoff received"));
        assert_eq!(
            sender.wait_idle(options()).await.unwrap().data.status,
            SessionStatus::Idle
        );
        saved = Some((
            a.target(),
            b.target(),
            client.initial_info().host_incarnation.clone(),
            task,
        ));
        stop(&host).await;
    }
}
