//! End-to-end verification of Phase 1 structured Host diagnostics across
//! startup recovery, hot-reload, network selection, access control, Turn/Model/Tool/Interaction
//! flows, Session mutations/fork/branch/deletion, usage queries, and delegation orchestration.
//! All assertions run against real production Host/Storage/Provider/Runtime/Tools with zero
//! secret or business-body leakage.
mod diagnostic_support;
mod os_pipe;

#[path = "../../../tests/support/config_file.rs"]
mod config_file;

use diagnostic_support::*;
use minicore_host_core::{
    ApprovalAnswer, Host, HostConfig, HostConfigurationFuture, HostConfigurationPreparer,
    InteractionAnswerData, LogLevel, ModelSettings, NetworkProfile, ProviderApi, ProviderSettings,
    RemoteSettings, UsageQueryRequest,
};
use minicore_host_diagnostics::{Options, Output, ShutdownOutcome};
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
use minicore_host_resources::{HostCredentials, HostResourceBuilder};
use minicore_host_transport::{HostClient, serve_stdio};
use serde_json::{Value, json};
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::Semaphore,
    task::JoinHandle,
};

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
    config.max_active_team_members = NonZeroUsize::new(1).unwrap();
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

async fn wait_reload_terminal(client: &HostClient, operation_id: OperationId) -> HostReloadReceipt {
    tokio::time::timeout(WAIT, async {
        loop {
            let receipt = client
                .receipt(operation_id.clone(), options())
                .await
                .unwrap();
            let Receipt::HostReload(reload) = receipt else {
                panic!("expected HostReload receipt");
            };
            if !matches!(
                reload.result,
                HostReloadResult::Preparing { .. } | HostReloadResult::Applying { .. }
            ) {
                return reload;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn phase1_diagnostics_cover_core_business_flows_without_leaking_private_content() {
    let temp = tempfile::tempdir().unwrap();
    let log_path = temp.path().join("host-business.jsonl");
    let mut logging = Options::new("diagnostic-business-flows");
    logging.level = tracing::Level::DEBUG;
    logging.output = Output::File(log_path.clone());
    let guard = minicore_host_diagnostics::install(logging).unwrap();

    // -------------------------------------------------------------------------
    // 1. Startup with one corrupted persisted Agent record -> recovery_item_failed + host.ready
    // -------------------------------------------------------------------------
    let data_dir = temp.path().join("data");
    let config_dir = temp.path().join("config");
    let workspace = tempfile::tempdir().unwrap();

    let main_http = HeaderHttp::start(vec![
        // Turn 1: bash tool call (ask approval) + final text
        HeaderReply::tool_call(
            "call-bash-1",
            "bash",
            json!({"command": PRIVATE_BASH_CMD}),
            Some(HEADER_REQ_ID),
        ),
        HeaderReply::text(Some(HEADER_REQ_ID)),
        // Turn 2 (delegation): spawn worker-alpha, attempt worker-beta (capacity rejected), wait, finish
        HeaderReply::tool_call(
            "call-delegate-1",
            "agent",
            json!({
                "action": "create",
                "resource": "session",
                "member": "worker-alpha",
                "settings": {"model": "diagnostic/child"},
                "text": BODY
            }),
            None,
        ),
        HeaderReply::tool_call(
            "call-delegate-2",
            "agent",
            json!({
                "action": "create",
                "resource": "session",
                "member": "worker-beta",
                "settings": {"model": "diagnostic/child"},
                "text": BODY
            }),
            None,
        ),
        HeaderReply::tool_call(
            "call-wait-1",
            "agent",
            json!({"action": "wait", "mode": "all", "timeout_ms": 5000}),
            None,
        ),
        HeaderReply::text(None),
    ])
    .await;
    let child_gate = Arc::new(Semaphore::new(0));
    let child_http =
        HeaderHttp::start(vec![HeaderReply::text(None).gated(child_gate.clone())]).await;
    // Bootstrap inline data dir so host.json has a valid Host identity, then inject
    // one corrupted persisted Agent record and reopen to exercise host.recovery_item_failed.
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

    // -------------------------------------------------------------------------
    // 2. Connections, Auth Rejection, Control Changes & Malformed RPC Frame
    // -------------------------------------------------------------------------
    let client = HostClient::in_process(host.clone()).unwrap();
    client.release_operator().unwrap();
    client.reclaim_operator().unwrap();

    // Rejected network auth (must never log WRONG_NETWORK_KEY)
    assert!(host.connect_network(WRONG_NETWORK_KEY).is_err());
    // Valid network connection + explicit close
    let net_handle = host.connect_network(NETWORK_KEY).unwrap();
    net_handle.close();

    // Malformed JSON frame over stdio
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

    // -------------------------------------------------------------------------
    // 3. Network selection (select -> revert to direct)
    // -------------------------------------------------------------------------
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

    // -------------------------------------------------------------------------
    // 4. Turn, Provider Transport Metadata, Tool Timing & Manual Approval Interaction
    // -------------------------------------------------------------------------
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
        .send(turn1_msg.clone(), options())
        .await
        .unwrap();
    // Wait for pending manual approval interaction and answer AllowOnce
    let (turn_id, load_id, interaction_id) = tokio::time::timeout(WAIT, async {
        loop {
            let state = main_session.state(options()).await.unwrap();
            if let (Some(turn_id), Some(load_id), Some(pending)) = (
                state.data.active_turn_id.clone(),
                state.data.load_id.clone(),
                state.data.pending_interactions.first(),
            ) {
                break (turn_id, load_id, pending.interaction_id.clone());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    main_session
        .answer_interaction(
            InteractionAnswerRequest {
                operation_id: OperationId::new().unwrap(),
                turn_id: turn_id.clone(),
                load_id,
                interaction_id,
                answer: InteractionAnswerData::Approval {
                    decision: ApprovalAnswer::AllowOnce,
                },
            },
            options(),
        )
        .await
        .unwrap();
    let turn1_done = main_session
        .wait_turn(turn_id.clone(), options())
        .await
        .unwrap();
    assert_eq!(
        turn1_done.data.info.as_ref().unwrap().outcome,
        Some(TurnOutcome::Completed)
    );

    // -------------------------------------------------------------------------
    // 5. Session Controls (pause/resume), Update (private title), Fork, Branch Select & Usage Query
    // -------------------------------------------------------------------------
    main_session
        .pause(
            SessionControlRequest {
                operation_id: OperationId::new().unwrap(),
            },
            options(),
        )
        .await
        .unwrap();
    main_session
        .resume(
            SessionControlRequest {
                operation_id: OperationId::new().unwrap(),
            },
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
            SessionUpdateRequest {
                operation_id: OperationId::new().unwrap(),
                expected_config_revision: 0,
                changes: update_changes,
            },
            options(),
        )
        .await
        .unwrap();

    let forked = main_session
        .fork_session(
            SessionForkRequest {
                operation_id: OperationId::new().unwrap(),
                turn_id: Some(turn_id.clone()),
                placement: SessionForkPlacement::Child,
            },
            options(),
        )
        .await
        .unwrap();
    let forked_ref = forked.data.clone();
    main_session
        .tree_select(
            SessionTreeSelectRequest {
                turn_id: Some(turn_id.clone()),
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

    // -------------------------------------------------------------------------
    // 6. Delegation: started, capacity_rejected (limit=1), wait_started/finished, settled & handoff
    // -------------------------------------------------------------------------
    let turn2_msg = input();
    main_session
        .send(turn2_msg.clone(), options())
        .await
        .unwrap();
    // Wait until child has started and parent has reached its 5th HTTP call (agent.wait)
    tokio::time::timeout(WAIT, child_http.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    // Replies 1 & 2 were Turn 1; replies 3, 4, 5 are spawn alpha, spawn beta, wait.
    // Wait until parent received reply 5 (which invokes agent.wait) before releasing child_gate.
    tokio::time::timeout(WAIT, main_http.started.acquire_many(5))
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::sleep(Duration::from_millis(20)).await;
    child_gate.add_permits(1);
    let turn2_done = result(&main_session, &turn2_msg.message_id).await;
    assert_eq!(
        turn2_done.data.info.as_ref().unwrap().outcome,
        Some(TurnOutcome::Completed)
    );
    main_http.finish().await;
    child_http.finish().await;

    // -------------------------------------------------------------------------
    // 7. Session Delete & Agent Delete (delete_accepted / delete_finished)
    // -------------------------------------------------------------------------
    let forked_client = client.session(forked_ref.clone());
    forked_client
        .delete(
            SessionDeleteRequest {
                operation_id: OperationId::new().unwrap(),
                close: true,
            },
            options(),
        )
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let sessions = client
                .sessions(
                    AgentRef {
                        host_id: client.initial_info().host_id.clone(),
                        agent_id: main_ref.agent_id.clone(),
                    },
                    options(),
                )
                .await
                .unwrap();
            if !sessions.iter().any(|s| s.id == forked_ref.session_id) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // Create an extra memory agent and delete it so agent.delete_accepted is exercised
    let extra = client.create_agent(create(None), options()).await.unwrap();
    let extra_agent = AgentRef {
        host_id: client.initial_info().host_id.clone(),
        agent_id: extra.agent_id.clone().unwrap(),
    };
    let extra_session_id = extra.session_id.clone().unwrap();
    client
        .delete_agent(
            extra_agent,
            AgentDeleteRequest {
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

    // -------------------------------------------------------------------------
    // 8. Hot-Reload: applied + session.model_migrated, restart_required, and reload_failed
    // -------------------------------------------------------------------------
    // 8a. Remove "diagnostic/chat" so open persisted session migrates to "diagnostic/fallback"
    let mut migrated_cfg = initial_config.clone();
    migrated_cfg.models.retain(|m| m.model.as_str() != MODEL);
    migrated_cfg.default_model = Some("diagnostic/fallback".parse().unwrap());
    config_file::write_host(&config_dir, &migrated_cfg);
    let reload_applied_op = client
        .reload(
            HostReloadRequest {
                operation_id: OperationId::new().unwrap(),
                expected_revision: 0,
            },
            options(),
        )
        .await
        .unwrap()
        .operation_id;
    let applied = wait_reload_terminal(&client, reload_applied_op).await;
    assert!(matches!(applied.result, HostReloadResult::Applied { .. }));

    // 8b. Restart-required reload (changing logging.level)
    let mut restart_cfg = migrated_cfg.clone();
    restart_cfg.logging.level = LogLevel::Debug;
    config_file::write_host(&config_dir, &restart_cfg);
    let reload_restart_op = client
        .reload(
            HostReloadRequest {
                operation_id: OperationId::new().unwrap(),
                expected_revision: 1,
            },
            options(),
        )
        .await
        .unwrap()
        .operation_id;
    let restart_receipt = wait_reload_terminal(&client, reload_restart_op).await;
    assert!(matches!(
        restart_receipt.result,
        HostReloadResult::RestartRequired { .. }
    ));

    // 8c. Failed reload (corrupt host.json)
    std::fs::write(config_dir.join("host.json"), "{ invalid json").unwrap();
    let reload_fail_op = client
        .reload(
            HostReloadRequest {
                operation_id: OperationId::new().unwrap(),
                expected_revision: 1,
            },
            options(),
        )
        .await
        .unwrap()
        .operation_id;
    let failed_receipt = wait_reload_terminal(&client, reload_fail_op).await;
    assert!(matches!(
        failed_receipt.result,
        HostReloadResult::Failed { .. }
    ));

    client.close();
    stop(&host).await;
    assert_eq!(
        guard.shutdown(Duration::from_secs(2)),
        ShutdownOutcome::Flushed
    );

    // -------------------------------------------------------------------------
    // Assertions on flushed JSONL log records
    // -------------------------------------------------------------------------
    let text = std::fs::read_to_string(&log_path).unwrap();
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();

    let by_event =
        |name: &str| -> Vec<&Value> { rows.iter().filter(|row| row["event"] == name).collect() };

    // 1. Recovery failure + Host ready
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

    // 2. Connections, Auth, Control, Frame rejection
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

    // 3. Network selection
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

    // 4. Turn, Provider transport metadata, Model finished, Tool started/finished, Interaction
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

    // 5. Session paused/resumed, updated, forked, branch_selected, usage_query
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

    let usage_q = by_event("usage.query_finished");
    assert_eq!(usage_q.len(), 1);
    assert_eq!(usage_q[0]["level"], "DEBUG");
    assert!(usage_q[0]["attributes"]["duration_ms"].is_u64());

    // 6. Delegation lifecycle + handoff enrichment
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
    assert_eq!(del_cap[0]["attributes"]["max_members"], 1);

    let wait_started = by_event("delegation.wait_started");
    assert_eq!(wait_started.len(), 1);
    assert_eq!(wait_started[0]["level"], "DEBUG");
    let wait_finished = by_event("delegation.wait_finished");
    assert_eq!(wait_finished.len(), 1);
    assert_eq!(wait_finished[0]["level"], "DEBUG");
    assert!(matches!(
        wait_finished[0]["attributes"]["wake_reason"].as_str(),
        Some("all_settled" | "input_available")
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

    let handoff = by_event("message.result_handed_off");
    assert_eq!(handoff.len(), 1);
    assert_eq!(handoff[0]["attributes"]["delegation_name"], "worker-alpha");
    assert_eq!(
        handoff[0]["attributes"]["delegated_by"],
        main_ref.session_id.as_str()
    );

    // 7. Deletion lifecycle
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

    // 8. Hot-reload + model migration
    assert!(by_event("host.reload_started").len() >= 3);
    assert_eq!(by_event("host.reload_applied").len(), 1);
    assert_eq!(by_event("host.reload_restart_required").len(), 1);
    assert_eq!(by_event("host.reload_failed").len(), 1);
    let migrated = by_event("session.model_migrated");
    assert!(migrated.iter().any(|r| {
        r["level"] == "WARN"
            && r["session_id"] == main_ref.session_id.as_str()
            && r["attributes"]["from_model"] == MODEL
            && r["attributes"]["to_model"] == "diagnostic/fallback"
    }));

    // Strict privacy check: zero leaked secrets, bodies, titles, commands, or paths.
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
