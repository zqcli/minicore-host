//! Production resource assembly with actual Host owners, OS pipes and loopback
//! TLS. The HTTP/SSE provider is a local fixture, never an external model.
use crate::common::wait_turn;
use crate::wss_common::{Clients as QueryClients, tls_server};
use minicore_host::*;
use minicore_host_core::runtime_resources::{HostCredentials, HostResourceBuilder};
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::mpsc,
    task::JoinHandle,
};

const MODEL_KEY: &str = "task027-fixture-only-model-secret";
const HOST_KEY: &str = "task027-fixture-only-host-secret";
const MODEL: &str = "provider-a/chat";

fn options() -> CallOptions {
    CallOptions {
        wait_timeout_ms: Some(5_000),
    }
}
fn value(value: impl serde::Serialize) -> Value {
    serde_json::to_value(value).unwrap()
}
fn selection() -> Vec<ToolBinding> {
    vec![ToolBinding {
        name: "agent".into(),
    }]
}
fn agent_request(tools: Vec<ToolBinding>) -> AgentCreate {
    let mut config = AgentConfig::default();
    config.session_defaults.model = MODEL.parse().unwrap();
    config.session_defaults.tools = tools;
    config.session_defaults.execution.compaction.enabled = false;
    AgentCreate {
        operation_id: OperationId::new().unwrap(),
        name: "Resource query acceptance".into(),
        mode: StorageMode::Memory,
        config,
        initial_message: None,
    }
}
fn target(receipt: &AgentCreateReceipt) -> SessionRef {
    SessionRef {
        agent_id: receipt.agent_id.clone().unwrap(),
        session_id: receipt.session_id.clone().unwrap(),
    }
}
fn agent_target(host: &HostClient, target: &SessionRef) -> AgentRef {
    AgentRef {
        host_id: host.initial_info().host_id.clone(),
        agent_id: target.agent_id.clone(),
    }
}
fn selected(target: ToolListTarget) -> ToolListRequest {
    ToolListRequest {
        target: Some(target),
    }
}
fn fault(error: CallError) -> Fault {
    match error {
        CallError::Business(fault) => fault,
        other => panic!("expected an owner Fault, got {other:?}"),
    }
}

struct HttpFixture {
    endpoint: String,
    requests: mpsc::UnboundedReceiver<Value>,
    task: JoinHandle<()>,
}
impl HttpFixture {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let (send, requests) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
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
                assert!(head.contains(&format!("Bearer {MODEL_KEY}")));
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
                let body = format!(
                    "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                    json!({"choices":[{"index":0,"delta":{"content":"Actual HTTP fixture response"},"finish_reason":null}]}),
                    json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})
                );
                let headers = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(headers.as_bytes()).await.unwrap();
                socket.write_all(body.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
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

struct Resources {
    host: Arc<Host>,
    config: HostConfig,
    builder: HostResourceBuilder,
    provider: HttpFixture,
}
impl Resources {
    async fn new() -> Self {
        let provider = HttpFixture::start().await;
        let baseurl = provider
            .endpoint
            .strip_suffix("/chat/completions")
            .unwrap()
            .to_owned();
        let config = HostConfig {
            workspace_roots: Vec::new(),
            inline_secrets: Default::default(),
            name: "Real configured Host".into(),
            prompts: minicore_host_core::HostPrompts {
                host: "Resource query acceptance framework".into(),
                ..Default::default()
            },
            default_model: None,
            providers: [(
                "fixture".into(),
                ProviderSettings {
                    baseurl,
                    api: minicore_host_core::ProviderApi::ChatCompletions,
                    api_key_env: "TASK027_MODEL_KEY".into(),
                    stream: None,
                    request_timeout_ms: None,
                    network: None,
                    headers: Vec::new(),
                },
            )]
            .into(),
            models: ["provider-b/chat", MODEL]
                .into_iter()
                .map(|name| ModelSettings {
                    model: name.parse().unwrap(),
                    provider: "fixture".into(),
                    provider_model: "configured-chat".into(),
                    stream: None,
                    context_window: 64_000,
                    supported_reasoning: vec![ReasoningPreference::Auto, ReasoningPreference::High],
                    default_reasoning: None,
                    supports_tools: true,
                    web_search: None,
                })
                .collect(),
            tools: selection(),
            remote: RemoteSettings {
                listen: None,
                access_key_env: Some("TASK027_HOST_KEY".into()),
            },
            logging: LogSettings::default(),
            ..HostConfig::default()
        };
        let builder = HostResourceBuilder::builtins().unwrap();
        let candidate = prepare(&builder, config.clone()).await;
        Self {
            host: Host::memory_configured(candidate).unwrap(),
            config,
            builder,
            provider,
        }
    }
}
async fn prepare(builder: &HostResourceBuilder, config: HostConfig) -> PreparedHostConfiguration {
    let credentials = HostCredentials {
        provider_keys: config
            .providers
            .keys()
            .map(|name| (name.clone(), SecretApiKey::new(MODEL_KEY).unwrap()))
            .collect(),
        remote_access_key: Some(HOST_KEY.into()),
    };
    builder
        .prepare_with_credentials(config, credentials)
        .await
        .unwrap()
}
async fn pipe_client(host: Arc<Host>) -> (HostClient, JoinHandle<std::io::Result<()>>) {
    let (to_server, input) = crate::os_pipe::pipe().await.unwrap();
    let (output, from_server) = crate::os_pipe::pipe().await.unwrap();
    let task = tokio::spawn(serve_stdio(host, input, output));
    (
        HostClient::stdio(from_server, to_server, options())
            .await
            .unwrap(),
        task,
    )
}
fn assert_public(value: &Value) {
    let serialized = serde_json::to_string(value).unwrap();
    assert!(!serialized.contains(MODEL_KEY));
    assert!(!serialized.contains(HOST_KEY));
    assert!(!serialized.contains("Bearer"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readonly_queries_share_real_config_models_and_explicit_tool_selections() {
    let mut resources = Resources::new().await;
    let operator = resources.host.connect().unwrap();
    let enabled = resources
        .host
        .create_agent_async(&operator.caller(), agent_request(vec![]))
        .await
        .unwrap();
    let disabled = resources
        .host
        .create_agent_async(&operator.caller(), agent_request(selection()))
        .await
        .unwrap();
    for (receipt, tools) in [(&enabled, selection()), (&disabled, vec![])] {
        resources
            .host
            .session_update(
                &operator.caller(),
                SessionUpdateRequest {
                    target: target(receipt).into(),
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                    expected_config_revision: 0,
                    changes: SessionUpdateChanges {
                        config: SessionConfigPatch {
                            tools: Some(tools),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                },
            )
            .await
            .unwrap();
    }
    let expected_tools = resources.host.tool_list(&operator.caller()).unwrap();
    assert_eq!(expected_tools.len(), 2);
    assert_eq!(expected_tools[0].name().as_str(), "agent");
    assert_eq!(expected_tools[1].name().as_str(), "find_history");
    let peers = QueryClients::new(resources.host.clone(), HOST_KEY, options()).await;
    for client in &peers.clients {
        assert!(!client.initial_info().can_operate);
        let config = client.config(options()).await.unwrap();
        assert_eq!(config.config_revision, 0);
        assert_eq!(config.providers.len(), 1);
        assert_eq!(config.providers[0].name, "fixture");
        assert_eq!(config.models.len(), 2);
        assert_eq!(
            config
                .remote
                .as_ref()
                .and_then(|r| r.access_key_env.as_deref()),
            Some("TASK027_HOST_KEY")
        );
        assert_public(&value(&config));
        let models = client.models(options()).await.unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].model.as_str(), MODEL);
        assert_eq!(models[1].model.as_str(), "provider-b/chat");
        assert_eq!(models[0].context_window, 64_000);
        assert_eq!(
            models[0].supported_reasoning,
            vec![ReasoningPreference::Auto, ReasoningPreference::High]
        );
        assert!(models[0].supports_tools);
        assert_public(&value(&models));
        assert!(value(&models)[0].get("kind").is_none());
        let available = client
            .tools(ToolListRequest::default(), options())
            .await
            .unwrap();
        assert_eq!(available, expected_tools);
        assert_public(&value(&available));
        for (receipt, agent_enabled, session_enabled) in
            [(&enabled, false, true), (&disabled, true, false)]
        {
            let session = target(receipt);
            let agent_tools = client
                .tools(
                    selected(ToolListTarget::Agent(agent_target(client, &session))),
                    options(),
                )
                .await
                .unwrap();
            let session_tools = client
                .tools(
                    selected(ToolListTarget::Session {
                        session_id: session.session_id,
                    }),
                    options(),
                )
                .await
                .unwrap();
            assert_eq!(
                agent_tools,
                if agent_enabled {
                    expected_tools.clone()
                } else {
                    vec![expected_tools[1].clone()]
                }
            );
            assert_eq!(
                session_tools,
                if session_enabled {
                    expected_tools.clone()
                } else {
                    vec![expected_tools[1].clone()]
                }
            );
        }
        assert_eq!(
            fault(
                client
                    .create_agent(agent_request(vec![]), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::HostAccessReadOnly)
        );
    }
    assert!(
        tokio::time::timeout(
            Duration::from_millis(25),
            resources.provider.requests.recv()
        )
        .await
        .is_err()
    );
    peers.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reload_queries_expose_real_removals_and_keep_missing_selections_as_faults() {
    let resources = Resources::new().await;
    let operator = resources.host.connect().unwrap();
    let created = resources
        .host
        .create_agent_async(&operator.caller(), agent_request(selection()))
        .await
        .unwrap();
    let session = target(&created);
    let peers = QueryClients::new(resources.host.clone(), HOST_KEY, options()).await;
    let mut next = resources.config.clone();
    next.name = "Reloaded resource set".into();
    next.models.clear();
    next.tools.clear();
    assert_eq!(
        resources
            .host
            .reload_configuration(
                &operator.caller(),
                0,
                prepare(&resources.builder, next.clone()).await
            )
            .await
            .unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new()
        }
    );
    for client in &peers.clients {
        let reloaded = client.config(options()).await.unwrap();
        assert_eq!(reloaded.config_revision, 1);
        assert!(reloaded.models.is_empty());
        assert!(client.models(options()).await.unwrap().is_empty());
        assert!(
            client
                .tools(ToolListRequest::default(), options())
                .await
                .unwrap()
                .is_empty()
        );
        for selection in [
            ToolListTarget::Agent(agent_target(client, &session)),
            ToolListTarget::Session {
                session_id: session.session_id.clone(),
            },
        ] {
            let missing = fault(
                client
                    .tools(selected(selection), options())
                    .await
                    .unwrap_err(),
            );
            assert_eq!(missing.kind(), Some(FaultKind::SessionResourceMissing));
            assert!(missing.message().contains("agent"));
        }
        let committed = client
            .session(session.clone())
            .info(options())
            .await
            .unwrap();
        assert_eq!(committed.config.model.as_str(), MODEL);
        assert_eq!(committed.config.tools, selection());
        let mut wrong_host = agent_target(client, &session);
        wrong_host.host_id = HostId::new().unwrap();
        assert_eq!(
            fault(
                client
                    .tools(selected(ToolListTarget::Agent(wrong_host)), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::HostOwnershipMismatch)
        );
        let missing_agent = AgentRef {
            host_id: client.initial_info().host_id.clone(),
            agent_id: AgentId::new().unwrap(),
        };
        assert_eq!(
            fault(
                client
                    .tools(selected(ToolListTarget::Agent(missing_agent)), options())
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::HostAgentNotFound)
        );
        assert_eq!(
            fault(
                client
                    .tools(
                        selected(ToolListTarget::Session {
                            session_id: SessionId::new().unwrap()
                        }),
                        options()
                    )
                    .await
                    .unwrap_err()
            )
            .kind(),
            Some(FaultKind::AgentSessionNotFound)
        );
    }
    peers.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_resource_references_execute_real_http_without_prior_list_queries() {
    for transport in 0..3 {
        let mut resources = Resources::new().await;
        let mut pipe = None;
        let mut tls = None;
        let client = match transport {
            0 => HostClient::in_process(resources.host.clone()).unwrap(),
            1 => {
                let (client, server) = pipe_client(resources.host.clone()).await;
                pipe = Some(server);
                client
            }
            2 => {
                let server = tls_server(resources.host.clone()).await;
                let client = server.client(HOST_KEY).await.unwrap();
                tls = Some(server);
                client
            }
            _ => unreachable!(),
        };
        let receipt = client
            .create_agent(agent_request(selection()), options())
            .await
            .unwrap();
        let session = client.session(target(&receipt));
        session
            .send(
                BindingExpectation::Current {},
                MessageInput {
                    message_id: MessageId::new().unwrap(),
                    mode: MessageMode::FollowUp,
                    text: "Use the already known model and tool references".into(),
                    in_reply_to: None,
                },
                options(),
            )
            .await
            .unwrap();
        let request = resources.provider.request().await;
        assert_eq!(request["model"], "configured-chat");
        let turn = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let data = session.state(options()).await.unwrap().data;
                if let Some(id) = data.active_turn_id {
                    return id;
                }
                if let Some(last) = data.last_result {
                    return last.turn_id;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let result = wait_turn(&session, &turn, options()).await.unwrap();
        assert_eq!(result.info().unwrap().outcome, Some(TurnOutcome::Completed));
        assert!(
            serde_json::to_string(&result.history())
                .unwrap()
                .contains("Actual HTTP fixture response")
        );
        let specs = client
            .tools(
                selected(ToolListTarget::Session {
                    session_id: target(&receipt).session_id,
                }),
                options(),
            )
            .await
            .unwrap();
        assert_eq!(request["tools"].as_array().unwrap().len(), specs.len());
        assert_eq!(
            request["tools"][0]["function"]["name"],
            specs[0].name().as_str()
        );
        assert_eq!(
            request["tools"][0]["function"]["description"],
            specs[0].description().as_str()
        );
        assert_eq!(
            request["tools"][0]["function"]["parameters"],
            *specs[0].input_schema()
        );
        client.close();
        if let Some(server) = pipe {
            server.await.unwrap().unwrap();
        }
        drop(tls);
    }
}

struct RawPipe {
    reader: BufReader<crate::os_pipe::Receiver>,
    writer: crate::os_pipe::Sender,
    task: JoinHandle<std::io::Result<()>>,
}
impl RawPipe {
    async fn new(host: Arc<Host>) -> Self {
        let (writer, input) = crate::os_pipe::pipe().await.unwrap();
        let (output, reader) = crate::os_pipe::pipe().await.unwrap();
        Self {
            reader: BufReader::new(reader),
            writer,
            task: tokio::spawn(serve_stdio(host, input, output)),
        }
    }
    async fn request(&mut self, id: i64, method: &str, params: Value) -> Value {
        let request = json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params});
        self.writer
            .write_all(serde_json::to_string(&request).unwrap().as_bytes())
            .await
            .unwrap();
        self.writer.write_all(b"\n").await.unwrap();
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(5), self.reader.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }
    async fn finish(self) {
        drop(self.writer);
        self.task.await.unwrap().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resource_rpc_shape_and_validation_match_on_real_pipes_and_tls() {
    let resources = Resources::new().await;
    let _operator = resources.host.connect().unwrap();
    let mut pipe = RawPipe::new(resources.host.clone()).await;
    let tls = tls_server(resources.host.clone()).await;
    let mut wss = tls.raw().await;
    assert_eq!(
        pipe.request(0, "initialize", json!({})).await["result"]["can_operate"],
        false
    );
    assert_eq!(
        wss.initialize(HOST_KEY).await["result"]["can_operate"],
        false
    );
    for (index, (method, params)) in [
        ("host.config.get", json!({})),
        ("provider.list", json!({})),
        ("model.list", json!({})),
        ("network.list", json!({})),
        ("tool.list", json!({})),
    ]
    .into_iter()
    .enumerate()
    {
        let stdio = pipe.request(index as i64 + 1, method, params.clone()).await;
        let network = wss.request(index as i64 + 1, method, params).await;
        assert!(stdio.get("error").is_none(), "{stdio}");
        assert_eq!(stdio, network);
        assert_public(&stdio);
    }
    let mixed = json!({"target":{"host_id":HostId::new().unwrap(),"agent_id":AgentId::new().unwrap(),"session_id":SessionId::new().unwrap()}});
    for (index, (method, params)) in [
        ("host.config.get", json!({"access_key":HOST_KEY})),
        ("model.list", json!({"target":MODEL})),
        ("tool.list", json!({"caller":{"can_operate":true}})),
        ("tool.list", json!({"target":{}})),
        ("tool.list", mixed),
    ]
    .into_iter()
    .enumerate()
    {
        let stdio = pipe
            .request(index as i64 + 10, method, params.clone())
            .await;
        let network = wss.request(index as i64 + 10, method, params).await;
        assert_eq!(stdio, network);
        assert_eq!(stdio["error"]["code"], -32602);
        assert_public(&stdio);
    }
    assert!(SUPPORTED_METHODS.contains(&"host.reload"));
    let invalid = pipe.request(30, "host.reload", json!({})).await;
    let network = wss.request(30, "host.reload", json!({})).await;
    assert_eq!(invalid, network);
    assert_eq!(invalid["error"]["code"], -32602);
    assert_eq!(
        pipe.request(31, "host.reload_config", json!({})).await["error"]["code"],
        -32601
    );
    pipe.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_and_network_catalog_and_multi_provider_network_select() {
    use minicore_host_core::{
        DIRECT_NETWORK, HeaderStringSource, HeaderValueSource, NetworkProfile, ProviderHeaderEntry,
        ProviderSettings,
    };

    let http = HttpFixture::start().await;
    let baseurl = http
        .endpoint
        .strip_suffix("/chat/completions")
        .unwrap()
        .to_owned();
    let mut config = HostConfig {
        name: "Multi-provider Host".into(),
        default_model: Some("alpha/m1".parse().unwrap()),
        default_network: Some("corp".into()),
        providers: [
            (
                "alpha".into(),
                ProviderSettings {
                    baseurl: baseurl.clone(),
                    api: minicore_host_core::ProviderApi::ChatCompletions,
                    api_key_env: "ALPHA_KEY".into(),
                    stream: None,
                    request_timeout_ms: Some(45_000),
                    network: Some("us_proxy".into()),
                    headers: Vec::new(),
                },
            ),
            (
                "beta".into(),
                ProviderSettings {
                    baseurl,
                    api: minicore_host_core::ProviderApi::ChatCompletions,
                    api_key_env: "BETA_KEY".into(),
                    stream: None,
                    request_timeout_ms: None,
                    network: Some(DIRECT_NETWORK.into()),
                    headers: Vec::new(),
                },
            ),
        ]
        .into(),
        models: vec![
            ModelSettings {
                model: "alpha/m1".parse().unwrap(),
                provider: "alpha".into(),
                provider_model: "m1".into(),
                stream: None,
                context_window: 64_000,
                supported_reasoning: vec![ReasoningPreference::Low, ReasoningPreference::High],
                default_reasoning: Some(ReasoningPreference::High),
                supports_tools: true,
                web_search: None,
            },
            ModelSettings {
                model: "beta/m1".parse().unwrap(),
                provider: "beta".into(),
                provider_model: "m1".into(),
                stream: None,
                context_window: 64_000,
                supported_reasoning: vec![ReasoningPreference::Auto],
                default_reasoning: None,
                supports_tools: true,
                web_search: None,
            },
        ],
        network: [
            (
                "corp".into(),
                NetworkProfile {
                    description: Some("Corporate gateway".into()),
                    proxy: Some("http://127.0.0.1:8080".into()),
                    ..Default::default()
                },
            ),
            (
                "us_proxy".into(),
                NetworkProfile {
                    description: Some("US proxy".into()),
                    proxy: Some("http://127.0.0.1:8081".into()),
                    ..Default::default()
                },
            ),
            (
                "missing_env".into(),
                NetworkProfile {
                    description: Some("Unavailable proxy".into()),
                    proxy: Some("$MINICORE_TEST_UNSET_PROXY_99999".into()),
                    ..Default::default()
                },
            ),
        ]
        .into(),
        remote: RemoteSettings {
            listen: None,
            access_key_env: Some("MULTI_HOST_KEY".into()),
        },
        ..HostConfig::default()
    };
    let hdr_idx = config.inline_secrets.push_header_literal("alpha-val");
    config
        .providers
        .get_mut("alpha")
        .unwrap()
        .headers
        .push(ProviderHeaderEntry::Pair {
            name: HeaderStringSource::Literal("X-Alpha".into()),
            value: HeaderValueSource::Inline(hdr_idx),
        });
    config.tools = selection();
    let builder = HostResourceBuilder::builtins().unwrap();
    let candidate = prepare(&builder, config).await;
    let host = Host::memory_configured(candidate).unwrap();
    let operator = HostClient::in_process(host.clone()).unwrap();
    let observer = HostClient::in_process(host).unwrap();

    let info = observer.info(options()).await.unwrap();
    assert_eq!(info.resources.providers, 2);
    assert_eq!(info.resources.networks, 3);
    assert_eq!(
        info.resources.default_model.as_ref().map(ModelRef::as_str),
        Some("alpha/m1")
    );
    assert_eq!(info.resources.default_network, "corp");

    let providers = observer.providers(options()).await.unwrap();
    assert_eq!(providers.len(), 2);
    assert_eq!(providers[0].name, "alpha");
    assert_eq!(providers[0].default_network.as_deref(), Some("us_proxy"));
    assert_eq!(providers[0].active_network, None);
    assert_eq!(providers[0].custom_header_count, 1);
    assert_eq!(providers[1].name, "beta");
    assert_eq!(
        providers[1].default_network.as_deref(),
        Some(DIRECT_NETWORK)
    );
    assert_eq!(providers[1].active_network, None);
    assert_eq!(providers[1].custom_header_count, 0);

    let models = observer.models(options()).await.unwrap();
    assert_eq!(models[0].provider, "alpha");
    assert_eq!(models[0].default_reasoning, Some(ReasoningPreference::High));
    assert!(!models[0].supports_web_search);

    let networks = observer.networks(options()).await.unwrap();
    assert_eq!(networks[0].name, DIRECT_NETWORK);
    assert!(networks[0].available);
    let missing = networks.iter().find(|n| n.name == "missing_env").unwrap();
    assert!(!missing.available);
    assert!(missing.unavailable_reason.is_some());

    let err = observer
        .select_network(
            NetworkSelectRequest {
                provider: Some("alpha".into()),
                network: Some(DIRECT_NETWORK.into()),
            },
            options(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, CallError::Business(f) if f.kind() == Some(FaultKind::HostAccessReadOnly))
    );

    let res = operator
        .select_network(
            NetworkSelectRequest {
                provider: Some("alpha".into()),
                network: Some(DIRECT_NETWORK.into()),
            },
            options(),
        )
        .await
        .unwrap();
    assert_eq!(res.provider.as_deref(), Some("alpha"));
    assert_eq!(res.active_network.as_deref(), Some(DIRECT_NETWORK));
    assert_eq!(res.default_network, "us_proxy");
    assert_eq!(res.effective_network, DIRECT_NETWORK);

    let providers = observer.providers(options()).await.unwrap();
    assert_eq!(providers[0].active_network.as_deref(), Some(DIRECT_NETWORK));
    assert_eq!(providers[1].active_network, None);

    let res = operator
        .select_network(
            NetworkSelectRequest {
                provider: None,
                network: Some("corp".into()),
            },
            options(),
        )
        .await
        .unwrap();
    assert_eq!(res.provider, None);
    assert_eq!(res.active_network.as_deref(), Some("corp"));
    assert_eq!(res.effective_network, "corp");
    let providers = observer.providers(options()).await.unwrap();
    assert_eq!(providers[0].active_network.as_deref(), Some("corp"));
    assert_eq!(providers[1].active_network.as_deref(), Some("corp"));

    let err = operator
        .select_network(
            NetworkSelectRequest {
                provider: Some("alpha".into()),
                network: Some("missing_env".into()),
            },
            options(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, CallError::Business(f) if f.kind() == Some(FaultKind::HostConfigInvalid))
    );

    let res = operator
        .select_network(
            NetworkSelectRequest {
                provider: None,
                network: None,
            },
            options(),
        )
        .await
        .unwrap();
    assert_eq!(res.active_network, None);
    assert_eq!(res.effective_network, "corp");
    let providers = observer.providers(options()).await.unwrap();
    assert_eq!(providers[0].active_network, None);
    assert_eq!(providers[1].active_network, None);
}
