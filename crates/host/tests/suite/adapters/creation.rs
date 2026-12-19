use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepted_creation_outlives_timeout_abandonment_and_disconnect() {
    for rpc in [false, true] {
        // Agent admission awaits validation first, so an arbitrary short client
        // deadline does not establish that its creation was ever accepted.
        // Exercise Agent abandonment only after its default-Session gate proves
        // acceptance. Session creation accepts before its first await and can
        // also deterministically exercise the SDK's real short wait timeout.
        accepted_creation_wait(rpc, false, true).await;
        for abandon in [false, true] {
            accepted_creation_wait(rpc, true, abandon).await;
        }
    }
}

async fn accepted_creation_wait(rpc: bool, session_creation: bool, abandon: bool) {
    let (host, resources) = fixture();
    let (client, server) = if rpc {
        let (c, s) = stdio(host.clone()).await;
        (c, Some(s))
    } else {
        (HostClient::in_process(host.clone()).unwrap(), None)
    };
    let existing = if session_creation {
        Some(create(&client).await.target().clone())
    } else {
        None
    };
    let gate = ValidationGate::new();
    let validation =
        resources.validate_calls.load(Ordering::SeqCst) + if session_creation { 1 } else { 2 };
    *resources.gate.lock().unwrap() = Some((validation, gate.clone()));
    let operation = OperationId::new().unwrap();
    let calling = {
        let client = client.clone();
        let operation_id = operation.clone();
        let existing = existing.clone();
        tokio::spawn(async move {
            let wait = options(if abandon { 5_000 } else { 30 });
            if let Some(existing) = existing {
                client
                    .create_session(
                        SessionCreate {
                            operation_id,
                            target: AgentRef {
                                host_id: client.initial_info().host_id.clone(),
                                agent_id: existing.agent_id,
                            },
                            mode: None,
                            overrides: None,
                            initial_message: Some(input("accepted creation input")),
                        },
                        wait,
                    )
                    .await
                    .map(|_| ())
            } else {
                let mut request = create_request();
                request.operation_id = operation_id;
                request.initial_message = Some(input("accepted creation input"));
                client.create_agent(request, wait).await.map(|_| ())
            }
        })
    };
    tokio::time::timeout(Duration::from_secs(3), gate.entered.acquire())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "creation acceptance gate: rpc={rpc}, session={session_creation}, abandon={abandon}, validations={}, caller_finished={}",
                resources.validate_calls.load(Ordering::SeqCst),
                calling.is_finished()
            )
        })
        .unwrap()
        .forget();
    // Slow accepted creation cannot obstruct unrelated connection traffic.
    assert_eq!(
        client.info(options(500)).await.unwrap().lifecycle,
        HostLifecycle::Running
    );
    if abandon {
        calling.abort();
        assert!(
            tokio::time::timeout(Duration::from_secs(3), calling)
                .await
                .expect("abandoned creation waiter did not stop")
                .unwrap_err()
                .is_cancelled()
        );
    } else {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), calling)
                .await
                .expect("accepted creation wait deadline did not finish")
                .unwrap()
                .unwrap_err(),
            CallError::WaitTimeout {
                wait_timeout_ms: 30
            }
        );
    }
    client.close();
    if let Some(server) = server {
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .expect("stdio close waited for accepted creation")
            .unwrap()
            .unwrap();
    }
    let replacement = HostClient::in_process(host.clone()).unwrap();
    assert!(replacement.initial_info().can_operate);
    gate.release();
    let expected_sessions = if session_creation { 2 } else { 1 };
    let target = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let agents = replacement
                .list_agents(AgentListRequest::default(), options(500))
                .await
                .unwrap()
                .items;
            if let Some(agent) = agents.first() {
                let agent_ref = AgentRef {
                    host_id: replacement.initial_info().host_id.clone(),
                    agent_id: agent.id.clone(),
                };
                let sessions = replacement
                    .list_sessions(agent_ref, SessionListRequest::default(), options(500))
                    .await
                    .unwrap()
                    .items;
                if sessions.len() == expected_sessions {
                    let created = sessions
                        .iter()
                        .find(|s| existing.as_ref().is_none_or(|old| s.id != old.session_id))
                        .unwrap();
                    break SessionRef {
                        agent_id: agent.id.clone(),
                        session_id: created.id.clone(),
                    };
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("accepted creation did not finish after releasing validation");
    let session = replacement.session(target.clone());
    tokio::time::timeout(Duration::from_secs(3), resources.model.started.acquire())
        .await
        .expect("accepted creation input did not start its model")
        .unwrap()
        .forget();
    let turn = running(&session).await;
    resources.model.finish.add_permits(1);
    assert_eq!(
        wait_turn(&session, &turn, options(2_000))
            .await
            .unwrap()
            .info()
            .unwrap()
            .outcome,
        Some(TurnOutcome::Completed)
    );
    assert_eq!(
        replacement
            .list_agents(AgentListRequest::default(), options(500))
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    assert_eq!(resources.model.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_creation_timeout_before_admission_leaves_no_agent() {
    let (host, resources) = fixture();
    let gate = ValidationGate::new();
    *resources.gate.lock().unwrap() = Some((1, gate.clone()));
    let client = HostClient::in_process(host).unwrap();
    let request = create_request();
    let calling = {
        let client = client.clone();
        tokio::spawn(async move { client.create_agent(request, options(30)).await })
    };
    tokio::time::timeout(Duration::from_secs(3), gate.entered.acquire())
        .await
        .expect("pre-admission validation gate did not start")
        .unwrap()
        .forget();
    let outcome = tokio::time::timeout(Duration::from_secs(3), calling)
        .await
        .expect("pre-admission call deadline did not finish")
        .unwrap();
    // Release the pure validation worker before assertions, including failure.
    // Its awaiting creation future is already gone; it cannot accept an Agent.
    gate.release();
    assert_eq!(
        outcome.unwrap_err(),
        CallError::WaitTimeout {
            wait_timeout_ms: 30
        }
    );
    assert_eq!(resources.validate_calls.load(Ordering::SeqCst), 1);
    assert!(
        client
            .list_agents(AgentListRequest::default(), options(500))
            .await
            .unwrap()
            .items
            .is_empty()
    );
}
