//! Canonical reload, TLS key rotation, and partial-frame deadline behavior.
use crate::common;
use crate::reload_common::*;
use minicore_host::*;
use minicore_host_core::runtime_resources::HostResourceBuilder;
use minicore_host_core::*;
use minicore_host_protocol::*;
use serde_json::{Value, json};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::{Semaphore, mpsc},
    task::JoinHandle,
};

#[tokio::test]
async fn production_default_preparer_and_validation_across_transports() {
    for transport in 0..2 {
        let builder = HostResourceBuilder::builtins().unwrap();
        let original = HostConfig {
            default_model: None,
            ..Default::default()
        };
        let directory = tempfile::tempdir().unwrap();
        let config_dir = directory.path().join("config");
        write_config(&config_dir, &original);
        let host =
            Host::open_directory_configured(directory.path().join("data"), &config_dir, |config| {
                builder.prepare(config)
            })
            .await
            .unwrap();
        let peer = Connected::new(host, transport).await;
        let mut candidate = original;
        candidate.workspace_roots = vec![directory.path().to_string_lossy().into_owned()];
        write_config(&config_dir, &candidate);
        let returned = peer.client.reload(request(0), options()).await.unwrap();
        assert_eq!(
            returned,
            HostReloadResult::Applied {
                config_revision: 1,
                agents: Vec::new(),
            }
        );
        let desc = peer.client.config(options()).await.unwrap();
        assert_eq!(desc.config_revision, 1);
        assert_eq!(desc.workspace_roots, candidate.workspace_roots);
        peer.finish().await;
    }
}

#[tokio::test]
async fn all_transports_check_readonly_stale_revision_faults_and_restart_reasons() {
    for transport in 0..3 {
        let (host, preparer) = CredentialFixture::host(config(), false).await;
        let operator = host.connect().unwrap();
        let reader = Connected::new(host.clone(), transport).await;
        assert!(!reader.client.initial_info().can_operate);
        for close in [false, true] {
            if close {
                operator.close();
            }
            assert_eq!(
                fault(
                    reader
                        .client
                        .reload(preparer.request(config(), 0), options())
                        .await
                        .unwrap_err()
                )
                .kind(),
                Some(FaultKind::HostAccessReadOnly)
            );
        }
        assert_eq!(preparer.count(), 0);
        let writer = Connected::new(host, transport).await;
        assert!(writer.client.initial_info().can_operate);
        assert_eq!(
            writer
                .client
                .reload(preparer.request(config(), 0), options())
                .await
                .unwrap(),
            HostReloadResult::Applied {
                config_revision: 1,
                agents: Vec::new(),
            }
        );
        assert_eq!(
            fault(
                writer
                    .client
                    .reload(preparer.request(config(), 0), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::HostConfigConflict)
        );
        let before = writer.client.config(options()).await.unwrap();
        let mut invalid = config();
        invalid.remote.access_key_env = Some(SOURCE_B.into());
        invalid.tools = vec![ToolBinding {
            name: "missing_static_tool".into(),
        }];
        let failed = writer
            .client
            .reload(preparer.request(invalid, 1), options())
            .await
            .unwrap();
        let HostReloadResult::Failed {
            config_revision,
            error,
        } = failed
        else {
            panic!("preparation should fail");
        };
        assert_eq!(config_revision, 1);
        assert_eq!(error.kind(), Some(FaultKind::HostConfigInvalid));
        assert_eq!(writer.client.config(options()).await.unwrap(), before);
        let mut restart = config();
        restart.name = "Must not publish this name".into();
        restart.logging.level = LogLevel::Debug;
        restart.remote.listen = Some("127.0.0.1:9999".parse().unwrap());
        restart.remote.access_key_env = Some(SOURCE_B.into());
        let restart_result = writer
            .client
            .reload(preparer.request(restart, 1), options())
            .await
            .unwrap();
        assert_eq!(
            restart_result,
            HostReloadResult::RestartRequired {
                config_revision: 1,
                fields: vec![RestartField::RemoteListen, RestartField::Logging],
            }
        );
        assert_eq!(writer.client.config(options()).await.unwrap(), before);
        assert_eq!(preparer.count(), 3);
        reader.finish().await;
        writer.finish().await;
    }
}

#[tokio::test]
async fn hosts_without_an_initial_preparer_and_raw_rpc_validation_match() {
    for transport in 0..3 {
        let (host, _) = common::fixture();
        host.configure_network_access(Some(KEY_A.into())).unwrap();
        let peer = Connected::new(host, transport).await;
        assert_eq!(
            fault(peer.client.reload(request(0), options()).await.unwrap_err()).kind(),
            Some(FaultKind::HostMethodUnavailable)
        );
        peer.finish().await;
    }

    let (host, preparer) = CredentialFixture::host(config(), false).await;
    let _operator = host.connect().unwrap();
    let mut pipe = RawStdio::new(host.clone());
    let server = tls_server(host).await;
    let mut wss = server.raw().await;
    assert_eq!(
        pipe.request(0, "initialize", json!({})).await["result"]["can_operate"],
        false
    );
    assert_eq!(wss.initialize(KEY_A).await["result"]["can_operate"], false);
    let valid = serde_json::to_value(preparer.request(config(), 0)).unwrap();
    let mut bad = vec![json!({}), json!({"request": valid.clone()})];
    for field in ["operation_id", "expected_revision"] {
        let mut value = valid.clone();
        value.as_object_mut().unwrap().remove(field);
        bad.push(value);
    }
    for (field, value) in [
        ("wait_timeout_ms", json!(1)),
        ("caller", json!({"can_operate": true})),
        ("access_key", json!(KEY_A)),
        ("host_id", json!(HostId::new().unwrap())),
        ("method", json!("host.reload")),
        ("operation_id", json!("not-an-operation-id")),
        ("expected_revision", json!(-1)),
    ] {
        let mut params = valid.clone();
        params[field] = value;
        bad.push(params);
    }
    for (i, params) in bad.into_iter().enumerate() {
        let local = pipe
            .request(i as i64 + 1, "host.reload", params.clone())
            .await;
        let network = wss.request(i as i64 + 1, "host.reload", params).await;
        assert_eq!(local, network);
        assert_eq!(local["error"]["code"], -32602, "{local}");
        assert!(!serde_json::to_string(&local).unwrap().contains(KEY_A));
    }
    let local = pipe.request(50, "host.reload", valid.clone()).await;
    assert_eq!(local, wss.request(50, "host.reload", valid).await);
    assert_eq!(local["error"]["code"], -32000);
    assert_eq!(
        local["error"]["data"]["code"],
        FaultKind::HostAccessReadOnly.code()
    );
    assert_eq!(
        pipe.request(51, "host.reload_config", json!({})).await["error"]["code"],
        -32601
    );
    assert_eq!(preparer.count(), 0);
    pipe.finish().await;
}

struct HttpFixture {
    endpoint: String,
    requests: mpsc::UnboundedReceiver<Value>,
    task: JoinHandle<()>,
}
impl HttpFixture {
    async fn start(text: &'static str, gate: Option<Arc<Semaphore>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let (send, requests) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let boundary = loop {
                if let Some(index) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                    break index + 4;
                }
                let mut chunk = [0; 4096];
                let count = socket.read(&mut chunk).await.unwrap();
                assert_ne!(count, 0);
                bytes.extend_from_slice(&chunk[..count]);
            };
            let head = String::from_utf8(bytes[..boundary].to_vec()).unwrap();
            let length: usize = head
                .lines()
                .find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    key.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse().unwrap())
                })
                .unwrap();
            while bytes.len() < boundary + length {
                let mut chunk = [0; 4096];
                let count = socket.read(&mut chunk).await.unwrap();
                assert_ne!(count, 0);
                bytes.extend_from_slice(&chunk[..count]);
            }
            send.send(serde_json::from_slice(&bytes[boundary..boundary + length]).unwrap())
                .unwrap();
            if let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
            let body = format!(
                "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":null}]}),
                json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})
            );
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            socket.write_all(headers.as_bytes()).await.unwrap();
            socket.write_all(body.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        });
        Self {
            endpoint,
            requests,
            task,
        }
    }
    async fn request(&mut self) -> Value {
        tokio::time::timeout(Duration::from_secs(5), self.requests.recv())
            .await
            .unwrap()
            .unwrap()
    }
}
impl Drop for HttpFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn subscription(client: &HostClient) -> SubscribeRequest {
    SubscribeRequest {
        scope: SubscriptionScope::Host {
            host_id: client.initial_info().host_id.clone(),
        },
        categories: [EventCategory::State].into_iter().collect(),
    }
}
async fn ended(subscription: &mut ClientSubscription) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match subscription.recv().await {
                Err(CallError::Connection { .. }) | Ok(None) => return,
                Ok(Some(_)) => {}
                other => panic!("unexpected stream result {other:?}"),
            }
        }
    })
    .await
    .unwrap();
}
fn input(text: &str) -> MessageInput {
    MessageInput {
        message_id: MessageId::new().unwrap(),
        mode: MessageMode::FollowUp,
        text: text.into(),
        in_reply_to: None,
    }
}

#[tokio::test]
async fn canonical_wss_rotation_keeps_an_accepted_http_turn_and_next_turn_binds_new_resources() {
    let finish_a = Arc::new(Semaphore::new(0));
    let finish_b = Arc::new(Semaphore::new(0));
    let mut provider_a =
        HttpFixture::start("A finished after rotation", Some(finish_a.clone())).await;
    let mut provider_b = HttpFixture::start("B finished", Some(finish_b.clone())).await;
    let base_url = |endpoint: &str| {
        endpoint
            .strip_suffix("/chat/completions")
            .unwrap()
            .to_owned()
    };
    let mut original = config();
    original.prompts.host = "FRAMEWORK A".into();
    original.providers.insert(
        "fixture-0".into(),
        minicore_host_core::ProviderSettings {
            baseurl: base_url(&provider_a.endpoint),
            api: minicore_host_core::ProviderApi::ChatCompletions,
            api_key_env: "TASK035_MODEL".into(),
            stream: None,
            request_timeout_ms: None,
            network: None,
            headers: Vec::new(),
        },
    );
    original.models = vec![ModelSettings {
        model: "fixture/chat".parse().unwrap(),
        provider: "fixture-0".into(),
        provider_model: "provider-A".into(),
        stream: None,
        context_window: 64_000,
        supported_reasoning: vec![ReasoningPreference::Auto],
        default_reasoning: None,
        supports_tools: true,
        web_search: None,
    }];
    let (host, preparer) = CredentialFixture::host(original.clone(), false).await;
    let server = tls_server(host.clone()).await;
    let operator = server.client(KEY_A).await.unwrap();
    let network_reader = server.client(KEY_A).await.unwrap();
    let mut raw_reader = server.raw().await;
    assert_eq!(
        raw_reader.initialize(KEY_A).await["result"]["can_operate"],
        false
    );
    let local = HostClient::in_process(host.clone()).unwrap();
    let (pipe, pipe_server) = stdio(host).await;
    let mut events = network_reader
        .subscribe(subscription(&network_reader), options())
        .await
        .unwrap();
    let before = operator.info(options()).await.unwrap().control;
    let mut agent = AgentConfig::default();
    agent.session_defaults.model = "fixture/chat".parse().unwrap();
    agent.session_defaults.execution.compaction.enabled = false;
    agent.role.instructions = "ROLE A".into();
    let created = operator
        .create_agent(
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "Actual HTTP turn".into(),
                mode: StorageMode::Memory,
                config: agent,
                initial_message: None,
            },
            options(),
        )
        .await
        .unwrap();
    let target = SessionTarget {
        session_id: created.session_id.unwrap(),
    };
    let session = operator.session(target.clone());
    session
        .send(
            BindingExpectation::Current {},
            input("first task"),
            options(),
        )
        .await
        .unwrap();
    let first_request = provider_a.request().await;
    let first_turn = common::running(&session).await;
    let mut same_key = original.clone();
    same_key.name = "Changed name, same actual key".into();
    same_key.remote.access_key_env = Some(SOURCE_ALIAS_A.into());
    let unchanged = operator
        .reload(preparer.request(same_key.clone(), 0), options())
        .await
        .unwrap();
    assert_eq!(
        unchanged,
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new(),
        }
    );
    assert_eq!(operator.info(options()).await.unwrap().control, before);
    assert!(
        network_reader
            .unsubscribe(
                UnsubscribeRequest {
                    subscription_id: events.result().subscription_id.clone()
                },
                options()
            )
            .await
            .unwrap()
            .ended
    );
    drop(events);
    events = network_reader
        .subscribe(subscription(&network_reader), options())
        .await
        .unwrap();
    let mut candidate = same_key;
    candidate.prompts.host = "FRAMEWORK B".into();
    candidate.providers.get_mut("fixture-0").unwrap().baseurl = base_url(&provider_b.endpoint);
    candidate.models[0].provider_model = "provider-B".into();
    candidate.remote.access_key_env = Some(SOURCE_B.into());
    let reload = preparer.request(candidate.clone(), 1);
    match operator.reload(reload, options()).await {
        Ok(result) => assert_eq!(
            result,
            HostReloadResult::Applied {
                config_revision: 2,
                agents: Vec::new(),
            }
        ),
        Err(CallError::Connection { .. }) => {}
        other => panic!("unexpected reload result: {other:?}"),
    }
    raw_reader.assert_disconnected().await;
    ended(&mut events).await;
    assert!(matches!(
        operator.info(options()).await,
        Err(CallError::Connection { .. })
    ));
    assert!(matches!(
        network_reader.info(options()).await,
        Err(CallError::Connection { .. })
    ));
    assert_eq!(
        fault(server.client(KEY_A).await.err().unwrap()).kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    for reader in [&local, &pipe] {
        let cfg = reader.config(options()).await.unwrap();
        assert_eq!(cfg.config_revision, 2);
        assert_eq!(
            cfg.remote
                .as_ref()
                .and_then(|r| r.access_key_env.as_deref()),
            Some(SOURCE_B)
        );
        assert!(!reader.info(options()).await.unwrap().control.occupied);
        assert_eq!(
            fault(
                reader
                    .reload(preparer.request(original.clone(), 2), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::HostAccessReadOnly)
        );
    }
    let replacement = server.client(KEY_B).await.unwrap();
    assert!(replacement.initial_info().can_operate);
    assert_eq!(preparer.count(), 2);
    finish_a.add_permits(1);
    let session = replacement.session(target);
    let first_result = common::wait_turn(&session, &first_turn, options())
        .await
        .unwrap();
    assert_eq!(
        first_result.info().unwrap().outcome,
        Some(TurnOutcome::Completed)
    );
    assert!(
        serde_json::to_string(&first_result.history())
            .unwrap()
            .contains("A finished after rotation")
    );
    session
        .send(
            BindingExpectation::Current {},
            input("next task"),
            options(),
        )
        .await
        .unwrap();
    let second_request = provider_b.request().await;
    let second_turn = common::running(&session).await;
    finish_b.add_permits(1);
    let second_result = common::wait_turn(&session, &second_turn, options())
        .await
        .unwrap();
    assert_eq!(
        second_result.info().unwrap().outcome,
        Some(TurnOutcome::Completed)
    );
    assert!(
        serde_json::to_string(&second_result.history())
            .unwrap()
            .contains("B finished")
    );
    for (body, model, framework) in [
        (&first_request, "provider-A", "FRAMEWORK A"),
        (&second_request, "provider-B", "FRAMEWORK A"),
    ] {
        assert_eq!(body["model"], model);
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(
            messages
                .iter()
                .filter(|message| {
                    message["content"].as_str().is_some_and(|s| {
                        s.starts_with(&format!("<host_instructions>\n{framework}\n"))
                    })
                })
                .count(),
            1
        );
        assert_eq!(
            messages
                .iter()
                .filter(|message| message["content"]
                    == "<role_instructions>\nROLE A\n</role_instructions>")
                .count(),
            1
        );
    }
    assert!(
        second_request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"] == "A finished after rotation")
    );
    let public = serde_json::to_string(&replacement.config(options()).await.unwrap()).unwrap();
    for key in [KEY_A, KEY_B, MODEL_KEY] {
        assert!(!public.contains(key));
    }
    pipe.close();
    pipe_server.await.unwrap().unwrap();
}

struct DelayedStdio {
    client: HostClient,
    partial_reply: Arc<Semaphore>,
    release: Arc<Semaphore>,
    tasks: Vec<JoinHandle<io::Result<()>>>,
}
impl DelayedStdio {
    async fn new(host: Arc<Host>) -> Self {
        let (client, front) = tokio::io::duplex(4096);
        let (reader, writer) = tokio::io::split(client);
        let (mut requests, mut responses) = tokio::io::split(front);
        let (back, server) = tokio::io::duplex(4096);
        let (replies, mut outgoing) = tokio::io::split(back);
        let (input, output) = tokio::io::split(server);
        let partial_reply = Arc::new(Semaphore::new(0));
        let release = Arc::new(Semaphore::new(0));
        let partial = partial_reply.clone();
        let gate = release.clone();
        let tasks = vec![
            tokio::spawn(serve_stdio(host, input, output)),
            tokio::spawn(async move {
                tokio::io::copy(&mut requests, &mut outgoing).await?;
                outgoing.shutdown().await
            }),
            tokio::spawn(async move {
                let mut replies = BufReader::new(replies);
                let mut delayed = false;
                loop {
                    let mut line = Vec::new();
                    if replies.read_until(b'\n', &mut line).await? == 0 {
                        return Ok(());
                    }
                    let response: Value = serde_json::from_slice(&line).unwrap();
                    if !delayed
                        && serde_json::from_value::<HostReloadResult>(response["result"].clone())
                            .is_ok()
                    {
                        delayed = true;
                        assert_eq!(line.pop(), Some(b'\n'));
                        responses.write_all(&line).await?;
                        partial.add_permits(1);
                        gate.acquire().await.unwrap().forget();
                        responses.write_all(b"\n").await?;
                    } else {
                        responses.write_all(&line).await?;
                    }
                }
            }),
        ];
        Self {
            client: HostClient::stdio(reader, writer, options()).await.unwrap(),
            partial_reply,
            release,
            tasks,
        }
    }
}
impl Drop for DelayedStdio {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[tokio::test]
async fn stdio_reload_deadline_and_disconnects_leave_accepted_reload_consistent() {
    let (host, preparer) = CredentialFixture::host(config(), true).await;
    let relay = DelayedStdio::new(host.clone()).await;
    let observer = HostClient::in_process(host.clone()).unwrap();
    let reload = preparer.request(config(), 0);
    tokio::time::pause();
    let mut calling = {
        let client = relay.client.clone();
        tokio::spawn(async move {
            client
                .reload(
                    reload,
                    CallOptions {
                        wait_timeout_ms: Some(40),
                    },
                )
                .await
        })
    };
    // Keep the deadline clock paused across real preparation/stdio work. A
    // runnable yield prevents auto-advance while the actual I/O barriers wait.
    loop {
        tokio::select! {
            result = &mut calling => panic!("reload completed before preparation: {result:?}"),
            _ = preparer.started() => break,
            () = tokio::task::yield_now() => {}
        }
    }
    preparer.release.add_permits(1);
    loop {
        tokio::select! {
            result = &mut calling => panic!("reload completed before its partial reply: {result:?}"),
            permit = relay.partial_reply.acquire() => {
                permit.unwrap().forget();
                break;
            }
            () = tokio::task::yield_now() => {}
        }
    }
    tokio::time::advance(Duration::from_millis(39)).await;
    tokio::task::yield_now().await;
    assert!(!calling.is_finished());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        calling.await.unwrap().unwrap_err(),
        CallError::WaitTimeout {
            wait_timeout_ms: 40
        }
    );
    tokio::time::resume();
    relay.release.add_permits(1);
    revision(&observer, 1).await;
    assert_eq!(preparer.count(), 1);
    assert_eq!(
        relay.client.info(options()).await.unwrap().control.revision,
        1
    );
    assert_eq!(
        fault(
            observer
                .reload(preparer.request(config(), 1), options())
                .await
                .unwrap_err()
        )
        .kind(),
        Some(FaultKind::HostAccessReadOnly)
    );
    relay.client.close();
    drop(relay);

    // Disconnect during preparation keeps the accepted owner running without replay.
    let (host, preparer) = CredentialFixture::host(config(), true).await;
    let server = tls_server(host.clone()).await;
    let mut original = server.raw().await;
    assert_eq!(
        original.initialize(KEY_A).await["result"]["can_operate"],
        true
    );
    let observer = HostClient::in_process(host).unwrap();
    let mut candidate = config();
    candidate.remote.access_key_env = Some(SOURCE_B.into());
    let reload = preparer.request(candidate.clone(), 0);
    original
        .write(json!({"jsonrpc":"2.0","id":1,"method":"host.reload","params":reload}))
        .await;
    preparer.started().await;
    original.socket.close(None).await.unwrap();
    drop(original);
    preparer.release.add_permits(1);
    revision(&observer, 1).await;
    assert_eq!(
        fault(server.client(KEY_A).await.err().unwrap()).kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    let replacement = server.client(KEY_B).await.unwrap();
    assert!(replacement.initial_info().can_operate);
    assert_eq!(
        replacement
            .config(options())
            .await
            .unwrap()
            .remote
            .as_ref()
            .and_then(|r| r.access_key_env.as_deref()),
        Some(SOURCE_B)
    );
    assert_eq!(preparer.count(), 1);
}
