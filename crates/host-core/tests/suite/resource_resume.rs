//! Real Host + Runtime + production HTTP/SSE on loopback, never a live provider.
use crate::support::input_context;
use crate::support::resources::http_server;

use minicore_host_core::runtime_resources::{HostCredentials, HostResourceBuilder};
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_provider::SecretApiKey;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Semaphore, mpsc};

struct Server {
    endpoint: String,
    requests: mpsc::UnboundedReceiver<Value>,
    task: tokio::task::JoinHandle<()>,
}
impl Server {
    async fn start(replies: Vec<(String, Option<Arc<Semaphore>>)>) -> Self {
        let (endpoint, requests, task) = http_server::start(replies).await;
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
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
fn answer(text: &str) -> String {
    format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":null}]}),
        json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})
    )
}
fn tool_answer() -> String {
    format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"probe-call","type":"function","function":{"name":"read","arguments":"{\"path\":\"marker.txt\"}"}}]},"finish_reason":null}]}),
        json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]})
    )
}
fn config(endpoint: &str) -> HostConfig {
    let baseurl = endpoint
        .strip_suffix("/chat/completions")
        .or_else(|| endpoint.strip_suffix("/responses"))
        .unwrap_or(endpoint)
        .to_owned();
    HostConfig {
        workspace_roots: Vec::new(),
        inline_secrets: Default::default(),
        name: "Configured Host".into(),
        prompts: minicore_host_core::HostPrompts {
            host: "FRAMEWORK A".into(),
            ..Default::default()
        },
        default_model: None,
        providers: [(
            "fixture".into(),
            ProviderSettings {
                baseurl,
                api: minicore_host_core::ProviderApi::ChatCompletions,
                api_key_env: "TASK023_MODEL_KEY".into(),
                stream: None,
                request_timeout_ms: None,
                network: None,
                headers: Vec::new(),
            },
        )]
        .into(),
        models: vec![ModelSettings {
            model: "custom/provider/chat".parse().unwrap(),
            provider: "fixture".into(),
            provider_model: "provider-A".into(),
            stream: None,
            context_window: 128_000,
            supported_reasoning: vec![ReasoningPreference::Auto],
            default_reasoning: None,
            supports_tools: true,
            web_search: None,
        }],
        tools: vec![],
        remote: RemoteSettings {
            listen: None,
            access_key_env: Some("TASK023_HOST_KEY".into()),
        },
        logging: LogSettings::default(),
        ..HostConfig::default()
    }
}
fn keys(config: &HostConfig, key: &str) -> HostCredentials {
    HostCredentials {
        provider_keys: config
            .providers
            .keys()
            .map(|name| {
                (
                    name.clone(),
                    SecretApiKey::new("fixture-model-secret").unwrap(),
                )
            })
            .collect(),
        remote_access_key: config.remote.access_key_env.as_ref().map(|_| key.into()),
    }
}
async fn prepare(
    builder: &HostResourceBuilder,
    config: HostConfig,
    key: &str,
) -> PreparedHostConfiguration {
    let credentials = keys(&config, key);
    builder
        .prepare_with_credentials(config, credentials)
        .await
        .unwrap()
}
fn request(tools: Vec<ToolBinding>, workspace: Option<WorkspaceRef>) -> AgentCreate {
    let mut config = AgentConfig::default();
    config.session_defaults.model = "custom/provider/chat".parse().unwrap();
    config.session_defaults.tools = tools;
    config.session_defaults.workspace = workspace;
    config.session_defaults.execution.compaction.enabled = false;
    // These resource/ordinary-tool fixtures exercise execution, not approval.
    config.session_defaults.execution.approval = ApprovalMode::Auto;
    config.role.instructions = "ROLE A".into();
    config.instructions = "AGENT A".into();
    AgentCreate {
        operation_id: OperationId::new().unwrap(),
        name: "Resource test".into(),
        mode: StorageMode::Memory,
        config,
        initial_message: None,
    }
}
async fn create(
    host: &Arc<Host>,
    caller: &CallerContext,
    tools: Vec<ToolBinding>,
    workspace: Option<WorkspaceRef>,
) -> SessionRef {
    let receipt = host
        .create_agent_async(caller, request(tools, workspace))
        .await
        .unwrap();
    SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    }
}
fn send(host: &Host, caller: &CallerContext, target: &SessionRef, text: &str) -> MessageId {
    let message_id = MessageId::new().unwrap();
    host.send(
        caller,
        SendMessage::new(
            MessageInput {
                message_id: message_id.clone(),
                mode: MessageMode::FollowUp,
                text: text.into(),
                in_reply_to: None,
            },
            target.clone(),
        ),
    )
    .unwrap();
    message_id
}
async fn settled(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    count: usize,
) -> Vec<TurnInfo> {
    let turns = crate::support::settled_turn_infos(host, caller, target, count).await;
    assert_eq!(turns.len(), count);
    assert!(
        turns
            .iter()
            .all(|turn| turn.outcome == Some(TurnOutcome::Completed)),
        "{turns:?}"
    );
    turns
}
async fn blocked(host: &Host, caller: &CallerContext, target: &SessionRef) -> SessionSnapshot {
    let mut states = host
        .session_states(caller, &SessionTarget::from(target))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = states.snapshot().unwrap();
            if state.data.block_reason.is_some() && !state.data.owned_work.preparing {
                return state;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}
fn selection() -> Vec<ToolBinding> {
    vec![ToolBinding {
        name: "read".into(),
    }]
}

#[tokio::test]
async fn implicit_history_is_read_only_and_scoped_to_prior_turns() {
    let mut server = Server::start(vec![
        (answer("earlier response"), None),
        (
            crate::support::resources::tool_answer("retrieve", "find_history", json!({})),
            None,
        ),
        (answer("done"), None),
    ])
    .await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let host =
        Host::memory_configured(prepare(&builder, config(&server.endpoint), "key").await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut creation = request(vec![], None);
    creation.config.session_defaults.execution.approval = ApprovalMode::Ask;
    let receipt = host.create_agent_async(&caller, creation).await.unwrap();
    let target = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    send(&host, &caller, &target, "earlier input");
    server.request().await;
    settled(&host, &caller, &target, 1).await;
    send(&host, &caller, &target, "current input");
    server.request().await;
    let response = server.request().await;
    let result = response["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool")
        .unwrap();
    let page: Value = serde_json::from_str(result["content"].as_str().unwrap()).unwrap();
    assert_eq!(page["untrusted_history"], true);
    assert_eq!(page["items"].as_array().unwrap().len(), 2);
    assert_eq!(page["items"][0]["text"], "earlier input");
    assert_eq!(page["items"][1]["text"], "earlier response");
    settled(&host, &caller, &target, 2).await;
    assert!(
        host.session_info(&caller, &SessionTarget::from(&target))
            .unwrap()
            .config
            .tools
            .is_empty()
    );
}

#[tokio::test]
async fn custom_history_selection_is_consistent_across_catalogs_and_rebind() {
    let mut cfg = config("http://127.0.0.1:1/v1");
    cfg.models[0].model = "test/model".parse().unwrap();
    cfg.tools = vec![ToolBinding {
        name: "find_history".into(),
    }];
    let spec = minicore_host_runtime::tools::ToolSpec::new(
        "find_history".parse().unwrap(),
        "Custom resolver declaration",
        json!({"type":"object"}),
    )
    .unwrap();
    let (resolver, _) = crate::support::persistent::resources();
    let mut selected = request(cfg.tools.clone(), None);
    selected.config.session_defaults.model = cfg.models[0].model.clone();
    let mut empty = request(vec![], None);
    empty.name = "No tools".into();
    empty.config.session_defaults.model = cfg.models[0].model.clone();
    let prepared =
        PreparedHostConfiguration::new(cfg, resolver, vec![spec.clone()], Some("key".into()))
            .unwrap();
    let host = Host::memory_configured(prepared).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let source = host.create_agent_async(&caller, selected).await.unwrap();
    let destination = host.create_agent_async(&caller, empty).await.unwrap();
    let agent = AgentRef {
        host_id: host.info(&caller).unwrap().host_id,
        agent_id: source.agent_id.unwrap(),
    };
    let target = SessionTarget::from(source.session_id.unwrap());
    let expected = [spec];
    assert_eq!(host.tool_list(&caller).unwrap(), expected);
    assert_eq!(host.tool_list_for_agent(&caller, &agent).unwrap(), expected);
    assert_eq!(
        host.tool_list_for_session(&caller, &target).unwrap(),
        expected
    );
    let preview = host
        .session_rebind_preview(
            &caller,
            SessionRebindPreviewRequest {
                target,
                target_agent_id: destination.agent_id.unwrap(),
                overrides: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(preview.tools_diff.removed, ["find_history"]);
    assert!(preview.tools_diff.added.is_empty());
}

#[tokio::test]
async fn model_without_tool_support_has_no_implicit_history_tool() {
    let mut server = Server::start(vec![(answer("done"), None)]).await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut cfg = config(&server.endpoint);
    cfg.models[0].supports_tools = false;
    let host = Host::memory_configured(prepare(&builder, cfg, "key").await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let explicit = request(
        vec![ToolBinding {
            name: "find_history".into(),
        }],
        None,
    );
    let error = host
        .create_agent_async(&caller, explicit)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), Some(FaultKind::SessionConfigInvalid));
    assert!(error.message().contains("does not support tools"));
    let target = create(&host, &caller, vec![], None).await;
    assert!(host.tool_list(&caller).unwrap().is_empty());
    assert!(
        host.tool_list_for_session(&caller, &SessionTarget::from(&target))
            .unwrap()
            .is_empty()
    );
    send(&host, &caller, &target, "plain");
    assert!(server.request().await.get("tools").is_none());
    settled(&host, &caller, &target, 1).await;
}

#[tokio::test]
async fn old_turn_keeps_actual_model_tools_role_agent_instructions_and_workspace_after_reload() {
    old_turn_resources_after_reload(false).await;
}

#[tokio::test]
async fn network_key_reload_keeps_real_old_turn_and_new_turn_resource_bindings() {
    old_turn_resources_after_reload(true).await;
}

async fn old_turn_resources_after_reload(network_operator: bool) {
    let gate = Arc::new(Semaphore::new(0));
    let mut server_a = Server::start(vec![
        (tool_answer(), Some(gate.clone())),
        (answer("A finished"), None),
    ])
    .await;
    let mut server_b = Server::start(vec![(answer("B finished"), None)]).await;
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("marker.txt"), "present\n").unwrap();
    let builder = Arc::new(HostResourceBuilder::builtins().unwrap());
    let mut original = config(&server_a.endpoint);
    original.tools = selection();
    let host =
        Host::memory_configured(prepare(&builder, original.clone(), "old-key").await).unwrap();
    let mut connection = if network_operator {
        host.connect_network("old-key").unwrap()
    } else {
        host.connect().unwrap()
    };
    let mut caller = connection.caller();
    let local_reader = host.connect().unwrap();
    let old_network = host.connect_network("old-key").unwrap();
    let target = create(
        &host,
        &caller,
        selection(),
        Some(WorkspaceRef {
            path: directory.path().to_str().unwrap().into(),
        }),
    )
    .await;
    send(&host, &caller, &target, "first task");
    let first = server_a.request().await;
    let mut candidate = original.clone();
    candidate.prompts.host = "FRAMEWORK B".into();
    candidate.providers.get_mut("fixture").unwrap().baseurl = server_b
        .endpoint
        .strip_suffix("/chat/completions")
        .unwrap()
        .to_owned();
    candidate.models[0].provider_model = "provider-B".into();
    candidate.tools.clear();
    assert_eq!(
        host.reload_configuration(
            &caller,
            0,
            prepare(&builder, candidate, "rotated-key").await,
        )
        .await
        .unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new()
        }
    );
    if network_operator {
        assert!(host.info(&caller).is_err());
        connection = host.connect_network("rotated-key").unwrap();
        assert!(connection.initial_info().can_operate);
        caller = connection.caller();
    }
    assert!(host.info(&old_network.caller()).is_err());
    assert!(host.info(&local_reader.caller()).is_ok());
    assert!(host.info(&caller).is_ok());
    host.session_update(
        &caller,
        SessionUpdateRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: 0,
            changes: SessionUpdateChanges {
                config: SessionConfigPatch {
                    role: Some(Role {
                        name: "Changed".into(),
                        description: String::new(),
                        instructions: "ROLE B".into(),
                    }),
                    instructions: Some("AGENT B".into()),
                    tools: Some(vec![]),
                    ..Default::default()
                },
                ..Default::default()
            },
        },
    )
    .await
    .unwrap();
    gate.add_permits(1);
    let second = server_a.request().await;
    settled(&host, &caller, &target, 1).await;
    let workspace_context = format!(
        "<workspace_context>\nWorkspace directory: {}\n</workspace_context>",
        std::fs::canonicalize(directory.path()).unwrap().display()
    );
    let role_agent_a = "<role_instructions>\nROLE A\n</role_instructions>\n\n<agent_instructions>\nAGENT A\n</agent_instructions>";
    for body in [&first, &second] {
        assert_eq!(body["model"], "provider-A");
        assert_eq!(body["tools"].as_array().unwrap().len(), 2);
        assert_eq!(body["tools"][0]["function"]["name"], "find_history");
        assert_eq!(body["tools"][1]["function"]["name"], "read");
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(
            messages
                .iter()
                .filter(|m| {
                    m["content"]
                        .as_str()
                        .is_some_and(|s| s.starts_with("<host_instructions>\nFRAMEWORK A\n"))
                })
                .count(),
            1
        );
        assert_eq!(
            messages
                .iter()
                .filter(|m| m["content"] == role_agent_a)
                .count(),
            1
        );
        assert_eq!(messages[0]["role"], "system");
        assert!(
            messages[0]["content"]
                .as_str()
                .unwrap()
                .starts_with("<host_instructions>\nFRAMEWORK A\n")
        );
        assert_eq!(messages[1]["role"], "system");
        assert_eq!(messages[1]["content"], role_agent_a);
        assert_eq!(messages[2]["role"], "system");
        assert_eq!(messages[2]["content"], workspace_context.as_str());
        assert_eq!(messages[3]["role"], "user");
        assert!(
            messages
                .iter()
                .any(|m| { m["role"] == "system" && m["content"] == workspace_context })
        );
    }
    assert!(second["messages"].as_array().unwrap().iter().any(|m| {
        m["role"] == "tool"
            && m["content"]
                .as_str()
                .is_some_and(|content| content.contains("marker.txt"))
    }));
    send(&host, &caller, &target, "next task");
    let third = server_b.request().await;
    settled(&host, &caller, &target, 2).await;
    assert_eq!(third["model"], "provider-B");
    assert_eq!(third["tools"].as_array().unwrap().len(), 1);
    assert_eq!(third["tools"][0]["function"]["name"], "find_history");
    let messages = third["messages"].as_array().unwrap();
    let role_agent_b = "<role_instructions>\nROLE B\n</role_instructions>\n\n<agent_instructions>\nAGENT B\n</agent_instructions>";
    assert_eq!(
        messages
            .iter()
            .filter(|m| {
                m["content"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("<host_instructions>\nFRAMEWORK B\n"))
            })
            .count(),
        1
    );
    assert_eq!(
        messages
            .iter()
            .filter(|m| m["content"] == role_agent_b)
            .count(),
        1
    );
    assert_eq!(messages[0]["role"], "system");
    assert!(
        messages[0]["content"]
            .as_str()
            .unwrap()
            .starts_with("<host_instructions>\nFRAMEWORK B\n")
    );
    assert_eq!(messages[1]["role"], "system");
    assert_eq!(messages[1]["content"], role_agent_b);
    assert_eq!(messages[2]["role"], "system");
    assert_eq!(messages[2]["content"], workspace_context.as_str());
    assert!(messages.iter().any(|m| m["content"] == "A finished"));
    assert!(
        !crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .iter()
            .any(|row| matches!(&row.item, HistoryItemData::User { text, .. } if ["FRAMEWORK", "ROLE A", "ROLE B", "AGENT A", "AGENT B"].iter().any(|needle| text.contains(needle))))
    );
}

#[tokio::test]
async fn empty_instruction_layers_and_role_metadata_add_no_system_messages() {
    let mut server = Server::start(vec![(answer("done"), None)]).await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut configured = config(&server.endpoint);
    configured.prompts.host.clear();
    let host = Host::memory_configured(prepare(&builder, configured, "key").await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut create = request(Vec::new(), None);
    create.config.role.name = "NAME IS NOT INSTRUCTIONS".into();
    create.config.role.description = "DESCRIPTION IS NOT INSTRUCTIONS".into();
    create.config.role.instructions.clear();
    create.config.instructions.clear();
    let receipt = host.create_agent_async(&caller, create).await.unwrap();
    let target = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    send(&host, &caller, &target, "task");
    let body = server.request().await;
    settled(&host, &caller, &target, 1).await;
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["role"], "user");
    assert!(!body.to_string().contains("NOT INSTRUCTIONS"));
}

#[tokio::test]
async fn removed_referenced_model_keeps_original_input_queued_and_can_be_restored() {
    let mut server = Server::start(vec![(answer("restored"), None)]).await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let original = config(&server.endpoint);
    let host =
        Host::memory_configured(prepare(&builder, original.clone(), "old-key").await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, vec![], None).await;
    let mut removed = original.clone();
    removed.models.clear();
    host.reload_configuration(&caller, 0, prepare(&builder, removed, "old-key").await)
        .await
        .unwrap();
    let message_id = send(&host, &caller, &target, "accepted once");
    let state = blocked(&host, &caller, &target).await;
    assert_eq!(state.data.next_turn[0].message_id, message_id);
    assert!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(state.data.last_result.is_none());
    assert_eq!(
        host.session_info(&caller, &SessionTarget::from(&target))
            .unwrap()
            .config
            .model,
        original.models[0].model
    );
    host.reload_configuration(&caller, 1, prepare(&builder, original, "old-key").await)
        .await
        .unwrap();
    // Explicitly commit the repaired selection; no accepted input is resent.
    host.session_update(
        &caller,
        SessionUpdateRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: 0,
            changes: SessionUpdateChanges {
                config: SessionConfigPatch {
                    model: Some("custom/provider/chat".parse().unwrap()),
                    ..Default::default()
                },
                ..Default::default()
            },
        },
    )
    .await
    .unwrap();
    let request = server.request().await;
    settled(&host, &caller, &target, 1).await;
    assert_single_input(&request, &message_id, "accepted once");
}

#[tokio::test]
async fn removed_tool_and_failed_workspace_binding_do_not_consume_inputs() {
    let directory = tempfile::tempdir().unwrap();
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut initial = config("http://127.0.0.1:1/v1/chat/completions");
    initial.tools = selection();
    let host =
        Host::memory_configured(prepare(&builder, initial.clone(), "old-key").await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(
        &host,
        &caller,
        selection(),
        Some(WorkspaceRef {
            path: directory.path().to_str().unwrap().into(),
        }),
    )
    .await;
    initial.tools.clear();
    host.reload_configuration(&caller, 0, prepare(&builder, initial, "old-key").await)
        .await
        .unwrap();
    let id = send(&host, &caller, &target, "keep for tool");
    let state = blocked(&host, &caller, &target).await;
    assert_eq!(state.data.next_turn[0].message_id, id);
    assert!(state.data.last_result.is_none());
    let missing = directory.path().join("missing");
    let other = create(
        &host,
        &caller,
        vec![],
        Some(WorkspaceRef {
            path: missing.to_str().unwrap().into(),
        }),
    )
    .await;
    let id = send(&host, &caller, &other, "keep for workspace");
    let state = blocked(&host, &caller, &other).await;
    assert_eq!(state.data.next_turn[0].message_id, id);
    assert!(
        crate::support::all_history(&host, &caller, &other)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn reload_rejects_restart_invalid_stale_and_readonly_without_rotating_keys() {
    let builder = HostResourceBuilder::builtins().unwrap();
    let initial = config("http://127.0.0.1:1/v1/chat/completions");
    let host =
        Host::memory_configured(prepare(&builder, initial.clone(), "old-key").await).unwrap();
    let local = host.connect().unwrap();
    let old = host.connect_network("old-key").unwrap();
    let caller = local.caller();
    let mut restart = initial.clone();
    restart.logging.level = LogLevel::Debug;
    restart.name = "must not apply".into();
    let result = host
        .reload_configuration(&caller, 0, prepare(&builder, restart, "new-key").await)
        .await
        .unwrap();
    assert_eq!(
        result,
        HostReloadResult::RestartRequired {
            config_revision: 0,
            fields: vec![RestartField::Logging]
        }
    );
    assert_eq!(host.info(&caller).unwrap().name, initial.name);
    assert!(host.info(&old.caller()).is_ok());
    assert!(host.connect_network("new-key").is_err());
    let mut invalid = initial.clone();
    invalid.providers.get_mut("fixture").unwrap().baseurl =
        "https://example.com/?key=private-secret".into();
    assert!(
        builder
            .prepare_with_credentials(invalid.clone(), keys(&invalid, "new-key"))
            .await
            .is_err()
    );
    assert!(host.info(&old.caller()).is_ok());
    let err = host
        .reload_configuration(
            &old.caller(),
            0,
            prepare(&builder, initial.clone(), "new-key").await,
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind(), Some(FaultKind::HostAccessReadOnly));
    let mut hot = initial.clone();
    hot.prompts.host = "NEW FRAMEWORK".into();
    host.reload_configuration(&caller, 0, prepare(&builder, hot.clone(), "old-key").await)
        .await
        .unwrap();
    assert!(host.info(&old.caller()).is_ok());
    let err = host
        .reload_configuration(&caller, 0, prepare(&builder, initial, "new-key").await)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), Some(FaultKind::HostConfigConflict));
    assert!(host.info(&old.caller()).is_ok());
    host.reload_configuration(&caller, 1, prepare(&builder, hot.clone(), "new-key").await)
        .await
        .unwrap();
    assert_eq!(
        host.info(&old.caller()).unwrap_err().kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    assert!(host.info(&caller).is_ok());
    assert!(host.connect_network("new-key").is_ok());
    let public = serde_json::to_string(&host.config_get(&caller).unwrap()).unwrap();
    assert!(
        !public.contains("old-key")
            && !public.contains("new-key")
            && !public.contains("fixture-model-secret")
    );
    assert!(!format!("{:?}", prepare(&builder, hot, "new-key").await).contains("new-key"));
    let models = host.model_list(&caller).unwrap();
    assert_eq!(models[0].model.as_str(), "custom/provider/chat");
    assert_eq!(
        models[0].supported_reasoning,
        vec![ReasoningPreference::Auto]
    );
    let tools = host.tool_list(&caller).unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].name().as_str(), "find_history");
}

#[tokio::test]
async fn persistent_config_uses_one_record_and_rebuilds_private_resources() {
    let directory = tempfile::tempdir().unwrap();
    let builder = HostResourceBuilder::builtins().unwrap();
    let initial = config("http://127.0.0.1:1/v1/chat/completions");
    let host = Host::open_configured(directory.path(), initial.clone(), |value| async {
        Ok(prepare(&builder, value, "old-key").await)
    })
    .await
    .unwrap();
    let local = host.connect().unwrap();
    let caller = local.caller();
    let identity = host.info(&caller).unwrap();
    let mut changed = initial.clone();
    changed.name = "Saved changed".into();
    host.reload_configuration(
        &caller,
        0,
        prepare(&builder, changed.clone(), "new-key").await,
    )
    .await
    .unwrap();
    let bytes = std::fs::read(directory.path().join("host.json")).unwrap();
    let raw = String::from_utf8(bytes).unwrap();
    assert!(
        !raw.contains("old-key")
            && !raw.contains("new-key")
            && !raw.contains("fixture-model-secret")
    );
    host.shutdown(
        &caller,
        HostShutdownRequest {
            operation_id: OperationId::new().unwrap(),
            strategy: HostShutdownStrategy::Force,
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while host.info(&caller).unwrap().lifecycle != HostLifecycle::Stopped {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let reopened = Host::open_configured(directory.path(), initial, |value| async {
        Ok(prepare(&builder, value, "new-key").await)
    })
    .await
    .unwrap();
    let connection = reopened.connect().unwrap();
    assert_eq!(
        reopened
            .config_get(&connection.caller())
            .unwrap()
            .config_revision,
        1
    );
    let identity2 = reopened.info(&connection.caller()).unwrap();
    assert_eq!(identity.host_id, identity2.host_id);
    assert_eq!(identity2.name, "Saved changed");
    assert_ne!(identity.host_incarnation, identity2.host_incarnation);
}

#[tokio::test]
async fn owned_compaction_is_available_and_unsupported_reasoning_is_explicit() {
    let builder = HostResourceBuilder::builtins().unwrap();
    let initial = config("http://127.0.0.1:1/v1/chat/completions");
    let host = Host::memory_configured(prepare(&builder, initial, "old-key").await).unwrap();
    let connection = host.connect().unwrap();
    let mut request = request(vec![], None);
    request.config.session_defaults.execution.compaction.enabled = true;
    host.create_agent_async(&connection.caller(), request.clone())
        .await
        .unwrap();
    request.config.session_defaults.execution.compaction.enabled = false;
    request.config.session_defaults.reasoning = ReasoningPreference::Ultra;
    assert_eq!(
        host.create_agent_async(&connection.caller(), request)
            .await
            .unwrap_err()
            .kind(),
        Some(FaultKind::SessionConfigInvalid)
    );
}

#[tokio::test]
async fn model_references_and_tool_queries_use_real_available_and_owner_selected_values() {
    let builder = HostResourceBuilder::builtins().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let mut initial = config("http://127.0.0.1:1/v1/chat/completions");
    initial.tools = vec![
        ToolBinding {
            name: "edit".into(),
        },
        ToolBinding {
            name: "read".into(),
        },
    ];
    let mut other = initial.models[0].clone();
    other.model = "another/provider/chat".parse().unwrap();
    initial.models.push(other);
    let host = Host::memory_configured(prepare(&builder, initial, "old-key").await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(
        &host,
        &caller,
        selection(),
        Some(WorkspaceRef {
            path: workspace.path().to_str().unwrap().into(),
        }),
    )
    .await;
    let models = host.model_list(&caller).unwrap();
    assert_eq!(
        models
            .iter()
            .map(|model| model.model.as_str())
            .collect::<Vec<_>>(),
        ["another/provider/chat", "custom/provider/chat"]
    );
    let all = host.tool_list(&caller).unwrap();
    assert_eq!(
        all.iter()
            .map(|tool| tool.name().as_str())
            .collect::<Vec<_>>(),
        ["edit", "find_history", "read"]
    );
    assert_eq!(
        host.tool_list_for_session(&caller, &SessionTarget::from(&target))
            .unwrap(),
        all[1..]
    );
    let agent = AgentRef {
        host_id: host.info(&caller).unwrap().host_id,
        agent_id: target.agent_id.clone(),
    };
    assert_eq!(host.tool_list_for_agent(&caller, &agent).unwrap(), all[1..]);
    host.session_update(
        &caller,
        SessionUpdateRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: 0,
            changes: SessionUpdateChanges {
                config: SessionConfigPatch {
                    tools: Some(vec![]),
                    ..Default::default()
                },
                ..Default::default()
            },
        },
    )
    .await
    .unwrap();
    assert_eq!(
        host.tool_list_for_session(&caller, &SessionTarget::from(&target))
            .unwrap(),
        vec![all[1].clone()]
    );
    assert_eq!(host.tool_list_for_agent(&caller, &agent).unwrap(), all[1..]);
    let public = serde_json::to_string(&(models, all)).unwrap();
    assert!(
        !public.contains("fixture-model-secret")
            && !public.contains("old-key")
            && !public.contains("endpoint")
            && !public.contains("TASK023_MODEL_KEY")
    );
}

#[path = "resource_resume/session_resource_resume.rs"]
mod session_resource_resume;

#[tokio::test]
async fn production_builder_prepares_programmatic_reload_without_an_extra_setter() {
    let builder = HostResourceBuilder::builtins().unwrap();
    let host =
        Host::memory_configured(builder.prepare(HostConfig::default()).await.unwrap()).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut candidate = host.config_get(&caller).unwrap();
    let cfg = HostConfig {
        name: "Assembled reload".into(),
        ..Default::default()
    };
    assert_eq!(
        host.reload_configuration(
            &caller,
            candidate.config_revision,
            builder.prepare(cfg).await.unwrap()
        )
        .await
        .unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new()
        }
    );
    candidate.config_revision = 1;
    assert_eq!(host.info(&caller).unwrap().name, "Assembled reload");
}

#[path = "resource_resume/compaction.rs"]
mod compaction;

fn assert_single_input(request: &Value, id: &MessageId, original: &str) {
    let users: Vec<_> = request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "user")
        .collect();
    assert_eq!(users.len(), 1, "the original queued input is consumed once");
    let (context, text) = input_context::decode(users[0]["content"].as_str().unwrap());
    assert_eq!(
        context,
        input_context::Context {
            message_id: id.clone(),
            source: MessageSource::User {},
            in_reply_to: None,
            mode: None,
            received_at: None,
            sender: None,
            delegation: None,
        }
    );
    assert_eq!(text, original);
}

#[tokio::test]
async fn host_retry_budget_is_frozen_per_turn_and_reloaded_for_the_next_turn() {
    let gate = Arc::new(Semaphore::new(0));
    let temporary = format!(
        "data: {}\n\n",
        json!({"error":{"code":"rate_limit_exceeded"}})
    );
    let mut server = Server::start(vec![
        (temporary.clone(), Some(gate.clone())),
        (temporary, None),
        (answer("retried once"), None),
    ])
    .await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut config = config(&server.endpoint);
    config.model_retries = 0;
    let host = Host::memory_configured(prepare(&builder, config.clone(), "key").await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, vec![], None).await;
    send(&host, &caller, &target, "before reload");
    server.request().await;
    config.model_retries = 1;
    host.reload_configuration(&caller, 0, prepare(&builder, config, "key").await)
        .await
        .unwrap();
    gate.add_permits(1);
    for expected in [1, 2] {
        let turns = crate::support::settled_turn_infos(&host, &caller, &target, expected).await;
        assert_eq!(turns[0].model_attempts, vec![1]);
        assert_eq!(turns[0].outcome, Some(TurnOutcome::Failed));
        if expected == 1 {
            assert!(server.requests.try_recv().is_err());
            send(&host, &caller, &target, "after reload");
        } else {
            assert_eq!(turns[1].model_attempts, vec![2]);
            assert_eq!(turns[1].outcome, Some(TurnOutcome::Completed));
        }
    }
    server.request().await;
    server.request().await;
    assert!(server.requests.try_recv().is_err());
}
