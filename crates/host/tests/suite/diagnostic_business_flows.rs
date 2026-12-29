//! End-to-end verification of Phase 1 structured Host diagnostics across
//! startup recovery, hot-reload, network selection, access control, Turn/Model/Tool/Interaction
//! flows, Session mutations/fork/branch/deletion, usage queries, and delegation orchestration.
//! All assertions run against real production Host/Storage/Provider/Runtime/Tools with zero
//! secret or business-body leakage.
use crate::app_support::config_file;
use crate::diagnostic_support::*;
use minicore_host::{HostClient, serve_stdio};
use minicore_host_core::runtime_resources::{HostCredentials, HostResourceBuilder};
use minicore_host_core::{
    ApprovalDecision, Host, HostConfig, HostConfigurationFuture, HostConfigurationPreparer,
    LogLevel, ModelSettings, NetworkProfile, ProviderApi, ProviderSettings, RemoteSettings,
    SessionListRequest, UsageQueryRequest,
};
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
use minicore_host_runtime::diagnostics::{Options, Output, ShutdownOutcome};
use serde_json::{Value, json};
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::Semaphore,
    task::JoinHandle,
};
use tracing::instrument::WithSubscriber;

const HEADER_REQ_ID: &str = "req-header-only-42";
const NETWORK_KEY: &str = "PRIVATE_NETWORK_ACCESS_KEY_888";
const WRONG_NETWORK_KEY: &str = "PRIVATE_WRONG_NETWORK_KEY_999";
const PRIVATE_TITLE: &str = "PRIVATE_SESSION_TITLE_999";
const PRIVATE_CORRUPT_AGENT: &str = "PRIVATE_CORRUPT_AGENT_JSON_777";
const PRIVATE_BASH_CMD: &str = "printf 'PRIVATE_BASH_STDOUT_666'";

struct HeaderReply {
    status: u16,
    body: String,
    request_id: Option<&'static str>,
    gate: Option<Arc<Semaphore>>,
}

impl HeaderReply {
    fn text(request_id: Option<&'static str>) -> Self {
        Self {
            status: 200,
            request_id,
            gate: None,
            body: format!(
                "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[{"index":0,"delta":{"content":ANSWER},"finish_reason":null}]}),
                json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})
            ),
        }
    }
    fn tool_call(id: &str, name: &str, arguments: Value, request_id: Option<&'static str>) -> Self {
        Self {
            status: 200,
            request_id,
            gate: None,
            body: format!(
                "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":id,"type":"function","function":{"name":name,"arguments":arguments.to_string()}}]},"finish_reason":null}]}),
                json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]})
            ),
        }
    }
    fn gated(mut self, gate: Arc<Semaphore>) -> Self {
        self.gate = Some(gate);
        self
    }
}

struct HeaderHttp {
    endpoint: String,
    started: Arc<Semaphore>,
    task: JoinHandle<()>,
}

impl HeaderHttp {
    async fn start(replies: Vec<HeaderReply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let started = Arc::new(Semaphore::new(0));
        let accepted = started.clone();
        let task = tokio::spawn(async move {
            for reply in replies {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let boundary = loop {
                    if let Some(at) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                        break at + 4;
                    }
                    let mut chunk = [0; 4096];
                    let read = socket.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0);
                    bytes.extend_from_slice(&chunk[..read]);
                };
                let head = std::str::from_utf8(&bytes[..boundary]).unwrap();
                let length: usize = head
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().unwrap())
                    })
                    .unwrap();
                while bytes.len() < boundary + length {
                    let mut chunk = [0; 4096];
                    let read = socket.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0);
                    bytes.extend_from_slice(&chunk[..read]);
                }
                accepted.add_permits(1);
                if let Some(gate) = reply.gate {
                    gate.acquire().await.unwrap().forget();
                }
                let kind = if reply.status == 200 {
                    "text/event-stream"
                } else {
                    "application/json"
                };
                let req_id_header = reply
                    .request_id
                    .map(|id| format!("x-request-id: {id}\r\n"))
                    .unwrap_or_default();
                let head = format!(
                    "HTTP/1.1 {} Fixture\r\nContent-Type: {kind}\r\n{req_id_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
                    reply.status,
                    reply.body.len()
                );
                socket.write_all(head.as_bytes()).await.unwrap();
                socket.write_all(reply.body.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        Self {
            endpoint,
            started,
            task,
        }
    }
    async fn finish(self) {
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap();
    }
}

fn full_config(main_endpoint: &str, child_endpoint: Option<&str>) -> HostConfig {
    let mut config = configuration(main_endpoint);
    config.tools = vec![
        ToolBinding {
            name: "bash".into(),
        },
        ToolBinding {
            name: "agent".into(),
        },
    ];
    config.models.push(ModelSettings {
        model: "diagnostic/fallback".parse().unwrap(),
        provider: "fixture".into(),
        provider_model: PROVIDER_MODEL.into(),
        stream: None,
        context_window: 128_000,
        supported_reasoning: vec![ReasoningPreference::Auto],
        default_reasoning: None,
        supports_tools: true,
        web_search: None,
    });
    if let Some(child_endpoint) = child_endpoint {
        let child_base = child_endpoint
            .strip_suffix("/chat/completions")
            .unwrap_or(child_endpoint)
            .to_owned();
        config.providers.insert(
            "child_fixture".into(),
            ProviderSettings {
                baseurl: child_base,
                api: ProviderApi::ChatCompletions,
                api_key_env: "TASK053_CHILD_FIXTURE_ONLY".into(),
                stream: None,
                request_timeout_ms: Some(5_000),
                network: None,
                headers: Vec::new(),
            },
        );
        config.models.push(ModelSettings {
            model: "diagnostic/child".parse().unwrap(),
            provider: "child_fixture".into(),
            provider_model: PROVIDER_MODEL.into(),
            stream: None,
            context_window: 128_000,
            supported_reasoning: vec![ReasoningPreference::Auto],
            default_reasoning: None,
            supports_tools: true,
            web_search: None,
        });
    }
    config.network.insert(
        "corp".into(),
        NetworkProfile {
            proxy: Some("http://127.0.0.1:9".into()),
            ..NetworkProfile::default()
        },
    );
    config.remote = RemoteSettings {
        listen: None,
        access_key_env: Some("TASK053_REMOTE_KEY".into()),
    };
    config.max_active_delegations = NonZeroUsize::new(1).unwrap();
    config
}

struct TestPreparer {
    builder: HostResourceBuilder,
}

impl TestPreparer {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            builder: HostResourceBuilder::builtins().unwrap(),
        })
    }
    fn credentials(config: &HostConfig) -> HostCredentials {
        let mut keys = BTreeMap::new();
        for name in config.providers.keys() {
            keys.insert(name.clone(), SecretApiKey::new(KEY).unwrap());
        }
        let remote_access_key = config
            .remote
            .access_key_env
            .as_ref()
            .map(|_| NETWORK_KEY.to_owned());
        HostCredentials {
            provider_keys: keys,
            remote_access_key,
        }
    }
}

impl HostConfigurationPreparer for TestPreparer {
    fn prepare(&self, config: HostConfig) -> HostConfigurationFuture<'_> {
        Box::pin(async move {
            let creds = Self::credentials(&config);
            self.builder.prepare_with_credentials(config, creds).await
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn phase1_diagnostics_cover_core_business_flows_without_leaking_private_content() {
    let _lock = lock().await;
    let temp = tempfile::tempdir().unwrap();
    let log_path = temp.path().join("host-business.jsonl");
    let mut logging = Options::new("diagnostic-business-flows");
    logging.level = tracing::Level::DEBUG;
    logging.output = Output::File(log_path.clone());
    let (dispatch, guard) = minicore_host_runtime::diagnostics::prepare(logging).unwrap();
    let (dispatch, emissions) = observe_diagnostics(dispatch, log_path.clone());
    let default_guard = tracing::dispatcher::set_default(&dispatch);

    let (data_dir, config_dir, workspace, bad_agent_id, main_ref, forked_ref) = async {
        let data_dir = temp.path().join("data");
        let config_dir = temp.path().join("config");
        let workspace = tempfile::tempdir().unwrap();

        let main_http = HeaderHttp::start(vec![
            HeaderReply::tool_call(
                "call-bash-1",
                "bash",
                json!({"command": PRIVATE_BASH_CMD}),
                Some(HEADER_REQ_ID),
            ),
            HeaderReply::text(Some(HEADER_REQ_ID)),
            HeaderReply::tool_call(
                "call-delegate-1",
                "agent",
                json!({
                    "action": "create",
                    "alias": "worker-alpha",
                    "model": "diagnostic/child",
                    "text": BODY
                }),
                None,
            ),
            HeaderReply::tool_call(
                "call-delegate-2",
                "agent",
                json!({
                    "action": "create",
                    "alias": "worker-beta",
                    "model": "diagnostic/child",
                    "text": BODY
                }),
                None,
            ),
            HeaderReply::tool_call(
                "call-wait-1",
                "agent",
                json!({"action": "wait", "timeout_ms": 5000}),
                None,
            ),
            HeaderReply::text(None),
        ])
        .await;
        let child_gate = Arc::new(Semaphore::new(0));
        let child_http =
            HeaderHttp::start(vec![HeaderReply::text(None).gated(child_gate.clone())]).await;
        let inline_data_dir = temp.path().join("inline-data");
        let initial_config = full_config(&main_http.endpoint, Some(&child_http.endpoint));
        config_file::write_host(&config_dir, &initial_config);
        let preparer = TestPreparer::new();
        let bad_agent_id = AgentId::new().unwrap();
        {
            let boot_preparer = preparer.clone();
            let boot_host =
                Host::open_configured(&inline_data_dir, initial_config.clone(), |cfg| async move {
                    let creds = TestPreparer::credentials(&cfg);
                    boot_preparer
                        .builder
                        .prepare_with_credentials(cfg, creds)
                        .await
                })
                .await
                .unwrap();
            stop(&boot_host).await;

            let agents_dir = inline_data_dir.join("agents");
            std::fs::create_dir_all(&agents_dir).unwrap();
            std::fs::write(
                agents_dir.join(format!("{}.json", bad_agent_id.as_str())),
                PRIVATE_CORRUPT_AGENT,
            )
            .unwrap();

            let recover_preparer = preparer.clone();
            let recovered_host =
                Host::open_configured(&inline_data_dir, initial_config.clone(), |cfg| async move {
                    let creds = TestPreparer::credentials(&cfg);
                    recover_preparer
                        .builder
                        .prepare_with_credentials(cfg, creds)
                        .await
                })
                .await
                .unwrap();
            stop(&recovered_host).await;
        }

        let initial_preparer = preparer.clone();
        let host = Host::open_directory_configured(&data_dir, &config_dir, |cfg| async move {
            let creds = TestPreparer::credentials(&cfg);
            initial_preparer
                .builder
                .prepare_with_credentials(cfg, creds)
                .await
                .map(|candidate| candidate.with_preparer(initial_preparer.clone()))
        })
        .await
        .unwrap();

        let client = HostClient::in_process(host.clone()).unwrap();
        client.release_operator().unwrap();
        client.reclaim_operator().unwrap();

        assert!(host.connect_network(WRONG_NETWORK_KEY).is_err());
        let net_handle = host.connect_network(NETWORK_KEY).unwrap();
        net_handle.close();

        {
            let (mut send, input_pipe) = crate::os_pipe::pipe().await.unwrap();
            let (output_pipe, receive) = crate::os_pipe::pipe().await.unwrap();
            let server = tokio::spawn(serve_stdio(host.clone(), input_pipe, output_pipe));
            let mut reader = BufReader::new(receive);
            send.write_all(b"{not valid json\n").await.unwrap();
            let mut line = String::new();
            tokio::time::timeout(WAIT, reader.read_line(&mut line))
                .await
                .unwrap()
                .unwrap();
            let reply: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(reply["error"]["code"], -32700);
            drop(send);
            server.await.unwrap().unwrap();
        }

        client
            .select_network(
                NetworkSelectRequest {
                    provider: Some("fixture".into()),
                    network: Some("corp".into()),
                },
                options(),
            )
            .await
            .unwrap();
        client
            .select_network(
                NetworkSelectRequest {
                    provider: Some("fixture".into()),
                    network: None,
                },
                options(),
            )
            .await
            .unwrap();

        let mut create_req = create(None);
        create_req.mode = StorageMode::Persistent;
        create_req.config.session_defaults.tools = vec![
            ToolBinding {
                name: "bash".into(),
            },
            ToolBinding {
                name: "agent".into(),
            },
        ];
        create_req.config.session_defaults.workspace = Some(WorkspaceRef {
            path: workspace.path().to_str().unwrap().into(),
        });
        create_req.config.session_defaults.execution.approval = ApprovalMode::Ask;
        let created = client.create_agent(create_req, options()).await.unwrap();
        let main_ref = target(&created);
        let main_session = client.session(main_ref.clone());

        let turn1_msg = input();
        main_session
            .send(BindingExpectation::Current {}, turn1_msg, options())
            .await
            .unwrap();
        let (turn_id, interaction_id) = tokio::time::timeout(WAIT, async {
            loop {
                let state = main_session.state(options()).await.unwrap();
                if let (Some(turn_id), Some(pending)) = (
                    state.data.active_turn_id.clone(),
                    state.data.pending_interactions.first(),
                ) {
                    break (turn_id, pending.interaction_id.clone());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        main_session
            .answer_interaction(
                BindingExpectation::Current {},
                OperationId::new().unwrap(),
                interaction_id,
                ApprovalDecision::AllowOnce,
                options(),
            )
            .await
            .unwrap();
        let turn1_done = wait_turn(&main_session, &turn_id).await;
        assert_eq!(
            turn1_done.info().unwrap().outcome,
            Some(TurnOutcome::Completed)
        );

        main_session
            .pause(
                BindingExpectation::Current {},
                OperationId::new().unwrap(),
                options(),
            )
            .await
            .unwrap();
        main_session
            .resume(
                BindingExpectation::Current {},
                OperationId::new().unwrap(),
                options(),
            )
            .await
            .unwrap();

        let update_changes = SessionUpdateChanges {
            title: NullablePatch::Set(PRIVATE_TITLE.into()),
            config: SessionConfigPatch {
                execution: Some(ExecutionSettings {
                    approval: ApprovalMode::Auto,
                    compaction: CompactionSettings {
                        enabled: false,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
                ..Default::default()
            },
        };
        main_session
            .update(
                BindingExpectation::Current {},
                OperationId::new().unwrap(),
                0,
                update_changes,
                options(),
            )
            .await
            .unwrap();

        let forked = main_session
            .fork_session(
                SessionForkRequest {
                    binding: BindingExpectation::Current {},
                    operation_id: OperationId::new().unwrap(),
                    anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                        turn_id.clone(),
                    )),
                    placement: SessionForkPlacement::Child,
                },
                options(),
            )
            .await
            .unwrap();
        let forked_ref = forked.data.session.clone();
        main_session
            .tree_select(
                SessionTreeSelectRequest {
                    binding: BindingExpectation::Current {},
                    anchor: Some(minicore_host_protocol::SessionTreeAnchor::Turn(
                        turn_id.clone(),
                    )),
                    edit_prompt: false,
                },
                options(),
            )
            .await
            .unwrap();

        let _usage = client
            .usage_query(UsageQueryRequest::default(), options())
            .await
            .unwrap();

        let prior = finished_count(&main_session).await;
        let turn2_msg = input();
        main_session
            .send(BindingExpectation::Current {}, turn2_msg, options())
            .await
            .unwrap();
        tokio::time::timeout(WAIT, child_http.started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        tokio::time::timeout(WAIT, main_http.started.acquire_many(5))
            .await
            .unwrap()
            .unwrap()
            .forget();
        tokio::time::timeout(
            WAIT,
            emissions.wait_for(|rows| {
                rows.iter()
                    .any(|row| row["event"] == "delegation.wait_started")
            }),
        )
        .await
        .expect("wait must capture the active delegation before settlement");
        child_gate.add_permits(1);
        let turn2_done = latest_result(&main_session, prior).await;
        assert_eq!(
            turn2_done.info().unwrap().outcome,
            Some(TurnOutcome::Completed)
        );
        main_http.finish().await;
        child_http.finish().await;

        let forked_client = client.session(forked_ref.clone());
        forked_client
            .delete(
                BindingExpectation::Current {},
                OperationId::new().unwrap(),
                true,
                options(),
            )
            .await
            .unwrap();
        tokio::time::timeout(WAIT, async {
            loop {
                let sessions = client
                    .list_sessions(
                        AgentRef {
                            host_id: client.initial_info().host_id.clone(),
                            agent_id: main_ref.agent_id.clone(),
                        },
                        SessionListRequest::default(),
                        options(),
                    )
                    .await
                    .unwrap()
                    .items;
                if !sessions.iter().any(|s| s.id == forked_ref.session_id) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let extra = client.create_agent(create(None), options()).await.unwrap();
        let extra_agent = AgentRef {
            host_id: client.initial_info().host_id.clone(),
            agent_id: extra.agent_id.clone().unwrap(),
        };
        let extra_session_id = extra.session_id.clone().unwrap();
        client
            .delete_agent(
                AgentDeleteRequest {
                    target: extra_agent,
                    operation_id: OperationId::new().unwrap(),
                    scope: AgentDeleteScope::Sessions {
                        session_ids: vec![extra_session_id],
                        close: true,
                    },
                },
                options(),
            )
            .await
            .unwrap();

        let mut migrated_cfg = initial_config.clone();
        migrated_cfg.models.retain(|m| m.model.as_str() != MODEL);
        migrated_cfg.default_model = Some("diagnostic/fallback".parse().unwrap());
        config_file::write_host(&config_dir, &migrated_cfg);
        let applied = client
            .reload(
                HostReloadRequest {
                    operation_id: OperationId::new().unwrap(),
                    expected_revision: 0,
                },
                options(),
            )
            .await
            .unwrap();
        assert!(matches!(applied, HostReloadResult::Applied { .. }));
        assert_eq!(
            main_session
                .info(options())
                .await
                .unwrap()
                .config
                .model
                .as_str(),
            MODEL
        );

        let mut restart_cfg = migrated_cfg.clone();
        restart_cfg.logging.level = LogLevel::Debug;
        config_file::write_host(&config_dir, &restart_cfg);
        let restart_receipt = client
            .reload(
                HostReloadRequest {
                    operation_id: OperationId::new().unwrap(),
                    expected_revision: 1,
                },
                options(),
            )
            .await
            .unwrap();
        assert!(matches!(
            restart_receipt,
            HostReloadResult::RestartRequired { .. }
        ));

        std::fs::write(config_dir.join("host.json"), "{ invalid json").unwrap();
        let failed_receipt = client
            .reload(
                HostReloadRequest {
                    operation_id: OperationId::new().unwrap(),
                    expected_revision: 1,
                },
                options(),
            )
            .await
            .unwrap();
        assert!(matches!(failed_receipt, HostReloadResult::Failed { .. }));

        client.close();
        stop(&host).await;
        (
            data_dir,
            config_dir,
            workspace,
            bad_agent_id,
            main_ref,
            forked_ref,
        )
    }
    .with_subscriber(dispatch.clone())
    .await;

    let _ = (&data_dir, &config_dir);
    drop(default_guard);
    assert_eq!(
        guard.shutdown(Duration::from_secs(2)),
        ShutdownOutcome::Flushed
    );

    let text = std::fs::read_to_string(&log_path).unwrap();
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();

    let by_event =
        |name: &str| -> Vec<&Value> { rows.iter().filter(|row| row["event"] == name).collect() };

    let recovery_failed = by_event("host.recovery_item_failed");
    assert_eq!(recovery_failed.len(), 1);
    assert_eq!(recovery_failed[0]["level"], "ERROR");
    assert_eq!(recovery_failed[0]["agent_id"], bad_agent_id.as_str());
    assert_eq!(recovery_failed[0]["attributes"]["item_kind"], "agent");

    let ready = by_event("host.ready");
    assert_eq!(ready.len(), 3);
    assert!(ready.iter().any(|r| {
        r["level"] == "INFO"
            && r["attributes"]["agents_failed"] == 1
            && r["attributes"]["models_count"].as_u64().unwrap() >= 2
            && r["attributes"]["tools_count"].as_u64().unwrap() >= 2
    }));

    let opened = by_event("transport.connection_opened");
    assert!(
        opened
            .iter()
            .any(|r| r["level"] == "INFO" && r["attributes"]["transport"] == "local")
    );
    assert!(
        opened
            .iter()
            .any(|r| r["level"] == "INFO" && r["attributes"]["transport"] == "network")
    );
    let closed = by_event("transport.connection_closed");
    assert!(
        closed
            .iter()
            .any(|r| r["level"] == "INFO" && r["attributes"]["transport"] == "network")
    );
    let auth_rejected = by_event("transport.auth_rejected");
    assert_eq!(auth_rejected.len(), 1);
    assert_eq!(auth_rejected[0]["level"], "WARN");
    assert_eq!(auth_rejected[0]["attributes"]["configured"], true);
    let control_changed = by_event("host.control_changed");
    assert!(
        control_changed
            .iter()
            .any(|r| r["attributes"]["action"] == "released")
    );
    assert!(
        control_changed
            .iter()
            .any(|r| r["attributes"]["action"] == "reclaimed")
    );
    let frame_rejected = by_event("transport.frame_rejected");
    assert_eq!(frame_rejected.len(), 1);
    assert_eq!(frame_rejected[0]["level"], "WARN");
    assert_eq!(frame_rejected[0]["attributes"]["rpc_code"], -32700);
    assert_eq!(frame_rejected[0]["attributes"]["initialized"], false);

    let net_sel = by_event("host.network_selected");
    assert_eq!(net_sel.len(), 2);
    assert!(
        net_sel.iter().any(|r| r["attributes"]["network"] == "corp"
            && r["attributes"]["effective_network"] == "corp")
    );
    assert!(
        net_sel
            .iter()
            .any(|r| r["attributes"].get("network").is_none()
                && r["attributes"]["effective_network"] == "direct")
    );

    let turn_started = by_event("turn.started");
    assert!(turn_started.iter().any(|r| {
        r["session_id"] == main_ref.session_id.as_str()
            && r["attributes"]["model"] == MODEL
            && r["attributes"]["reasoning"] == "auto"
            && r["attributes"]["tools_count"].as_u64().unwrap() >= 2
    }));

    let transport_finished = by_event("model.transport_finished");
    assert!(transport_finished.iter().any(|r| {
        r["level"] == "DEBUG"
            && r["attributes"]["api"] == "chat_completions"
            && r["attributes"]["stream_transport"] == "sse"
            && r["attributes"]["model"] == MODEL
            && r["attributes"]["provider"] == "fixture"
            && r["attributes"]["network"] == "direct"
            && r["attributes"]["upstream_request_id"] == HEADER_REQ_ID
            && r["attributes"]["first_token_ms"].is_u64()
    }));

    let model_finished = by_event("model.finished");
    assert!(model_finished.iter().any(|r| {
        r["level"] == "DEBUG"
            && r["attributes"]["model"] == MODEL
            && r["attributes"]["provider"] == "fixture"
            && r["attributes"]["duration_ms"].is_u64()
    }));

    let tool_started = by_event("tool.started");
    assert!(tool_started.iter().any(|r| {
        r["level"] == "DEBUG"
            && r["tool_call_id"] == "call-bash-1"
            && r["attributes"]["tool_name"] == "bash"
    }));
    let tool_finished = by_event("tool.finished");
    assert!(tool_finished.iter().any(|r| {
        r["tool_call_id"] == "call-bash-1" && r["attributes"]["duration_ms"].is_u64()
    }));

    let int_req = by_event("interaction.requested");
    assert_eq!(int_req.len(), 1);
    assert_eq!(int_req[0]["level"], "INFO");
    assert_eq!(int_req[0]["attributes"]["tool_name"], "bash");
    assert_eq!(int_req[0]["attributes"]["kind"], "approval");
    let int_res = by_event("interaction.resolved");
    assert_eq!(int_res.len(), 1);
    assert_eq!(int_res[0]["level"], "INFO");
    assert_eq!(int_res[0]["attributes"]["resolution"], "answered");
    assert_eq!(int_res[0]["attributes"]["decision"], "allow_once");
    assert!(int_res[0]["attributes"]["duration_ms"].is_u64());

    let paused = by_event("session.paused");
    assert!(paused.iter().any(|r| {
        r["level"] == "INFO"
            && r["session_id"] == main_ref.session_id.as_str()
            && r["attributes"]["reason"] == "pause"
            && r["attributes"]["paused"] == true
    }));
    let resumed = by_event("session.resumed");
    assert!(resumed.iter().any(|r| {
        r["level"] == "INFO"
            && r["session_id"] == main_ref.session_id.as_str()
            && r["attributes"]["reason"] == "resume"
            && r["attributes"]["paused"] == false
    }));
    let updated = by_event("session.updated");
    assert!(updated.iter().any(|r| {
        r["level"] == "INFO"
            && r["session_id"] == main_ref.session_id.as_str()
            && r["attributes"]["title_changed"] == true
    }));
    let forked_events = by_event("session.forked");
    assert_eq!(forked_events.len(), 1);
    assert_eq!(forked_events[0]["level"], "INFO");
    assert_eq!(
        forked_events[0]["session_id"],
        forked_ref.session_id.as_str()
    );
    assert_eq!(
        forked_events[0]["attributes"]["origin_session_id"],
        main_ref.session_id.as_str()
    );
    let branch_sel = by_event("session.branch_selected");
    assert_eq!(branch_sel.len(), 1);
    assert_eq!(branch_sel[0]["level"], "INFO");

    let del_started = by_event("delegation.started");
    assert_eq!(del_started.len(), 1);
    assert_eq!(del_started[0]["level"], "INFO");
    assert_eq!(
        del_started[0]["attributes"]["delegation_name"],
        "worker-alpha"
    );
    assert_eq!(
        del_started[0]["attributes"]["delegated_by"],
        main_ref.session_id.as_str()
    );

    let del_cap = by_event("delegation.capacity_rejected");
    assert_eq!(del_cap.len(), 1);
    assert_eq!(del_cap[0]["level"], "WARN");
    assert_eq!(del_cap[0]["attributes"]["delegation_name"], "worker-beta");
    assert_eq!(del_cap[0]["attributes"]["max_active_delegations"], 1);

    let wait_started = by_event("delegation.wait_started");
    assert_eq!(wait_started.len(), 1);
    assert_eq!(wait_started[0]["level"], "DEBUG");
    let wait_finished = by_event("delegation.wait_finished");
    assert_eq!(wait_finished.len(), 1);
    assert_eq!(wait_finished[0]["level"], "DEBUG");
    assert!(matches!(
        wait_finished[0]["attributes"]["wake_reason"].as_str(),
        Some("delegation_settled" | "input_available")
    ));

    let del_settled = by_event("delegation.settled");
    assert_eq!(del_settled.len(), 1);
    assert_eq!(del_settled[0]["level"], "INFO");
    assert_eq!(
        del_settled[0]["attributes"]["delegation_name"],
        "worker-alpha"
    );
    assert_eq!(del_settled[0]["attributes"]["outcome"], "completed");
    assert_eq!(del_settled[0]["attributes"]["delivered"], true);
    assert_eq!(
        del_settled[0]["attributes"]["delegated_by"],
        main_ref.session_id.as_str()
    );

    assert!(
        by_event("session.delete_accepted")
            .iter()
            .any(|r| r["level"] == "INFO" && r["session_id"] == forked_ref.session_id.as_str())
    );
    assert!(
        by_event("session.delete_finished")
            .iter()
            .any(|r| r["level"] == "INFO" && r["session_id"] == forked_ref.session_id.as_str())
    );
    assert!(
        by_event("agent.delete_accepted")
            .iter()
            .any(|r| r["level"] == "INFO")
    );

    assert!(by_event("host.reload_started").len() >= 3);
    assert_eq!(by_event("host.reload_applied").len(), 1);
    assert_eq!(by_event("host.reload_restart_required").len(), 1);
    assert_eq!(by_event("host.reload_failed").len(), 1);
    assert!(by_event("session.model_migrated").is_empty());

    for private in [
        KEY,
        ROLE,
        BODY,
        ANSWER,
        FRAMEWORK,
        PROVIDER_MODEL,
        ERROR_BODY,
        NETWORK_KEY,
        WRONG_NETWORK_KEY,
        PRIVATE_TITLE,
        PRIVATE_CORRUPT_AGENT,
        PRIVATE_BASH_CMD,
        "PRIVATE_BASH_STDOUT_666",
        temp.path().to_str().unwrap(),
        workspace.path().to_str().unwrap(),
    ] {
        assert!(
            !text.contains(private),
            "diagnostic log leaked private string: {private}"
        );
    }
}
