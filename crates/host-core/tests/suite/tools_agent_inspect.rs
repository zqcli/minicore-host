//! Real-owner catalog, local alias and Session history inspection.
use crate::support::gated_host::Fixture;
use minicore_host_core::{HostConfig, ModelSettings, ProviderSettings};
use minicore_host_protocol::*;
use serde_json::json;

#[tokio::test]
async fn inspect_overview_includes_available_agents_and_available_models_and_session_views() {
    let mut host_config = HostConfig::default();
    host_config.providers.insert(
        "openai".into(),
        ProviderSettings {
            baseurl: "https://example.invalid/v1".into(),
            api: ProviderApi::Responses,
            api_key_env: "MISSING_ENV_FOR_TEST".into(),
            stream: None,
            request_timeout_ms: None,
            network: None,
            headers: Vec::new(),
        },
    );
    host_config.models.push(ModelSettings {
        model: "openai/gpt-5".parse().unwrap(),
        provider: "openai".into(),
        provider_model: "gpt-5".into(),
        stream: None,
        context_window: 128_000,
        supported_reasoning: vec![ReasoningPreference::Auto],
        default_reasoning: None,
        supports_tools: true,
        web_search: None,
    });

    let (mut f, _resources) = Fixture::with_configuration(host_config);
    let mut agent_config = AgentConfig::default();
    agent_config.role.name = "Coordinator".into();
    agent_config.session_defaults.model = "openai/gpt-5".parse().unwrap();
    agent_config.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    let mut peer_config = agent_config.clone();
    peer_config.role.name = "Reviewer".into();
    peer_config.role.description = "Reviews diffs".into();

    let caller = f.connection.caller();
    let root_receipt = f
        .host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "coordinator".into(),
                mode: StorageMode::Memory,
                config: agent_config,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let _peer_receipt = f
        .host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "reviewer".into(),
                mode: StorageMode::Memory,
                config: peer_config,
                initial_message: None,
            },
        )
        .await
        .unwrap();

    let root = SessionRef {
        agent_id: root_receipt.agent_id.unwrap(),
        session_id: root_receipt.session_id.unwrap(),
    };
    f.send(&root, "coordinate inspection");
    let mut root_call = f.next(&root).await;

    // 1. `inspect` defaults to `"overview"` and exposes both `available_agents` and `available_models`.
    root_call.tool("inspect-overview", json!({"action":"inspect"}));
    root_call = f.next(&root).await;
    let overview = root_call.last_tool_result();
    assert!(overview["delegation_capacity"].is_object());
    assert_eq!(overview["session"], json!(root));
    assert_eq!(overview["delegation_capacity"]["used"], 0);
    assert_eq!(overview["aliases"], json!({}));
    assert_eq!(overview["incoming"], json!([]));
    assert_eq!(overview["outgoing"], json!([]));
    let agents = overview["available_agents"].as_array().unwrap();
    assert_eq!(agents.len(), 2);
    assert!(
        agents
            .iter()
            .any(|entry| entry["role"] == "Reviewer" && entry["self"] == false)
    );
    assert!(
        agents
            .iter()
            .any(|entry| entry["role"] == "Coordinator" && entry["self"] == true)
    );
    let models = overview["available_models"].as_array().unwrap();
    assert!(
        !models.is_empty(),
        "available_models must be populated in inspect(target=\"overview\"): {overview}"
    );
    assert!(
        models.iter().any(|entry| entry == "openai/gpt-5"),
        "expected configured model in available_models: {overview}"
    );

    // 2. Inspect the caller, the child via its local alias, and the child’s parent.
    root_call.tool(
        "spawn-worker",
        json!({"action":"create","alias":"worker","text":"do work"}),
    );
    let (root_step2, child_call) = f.delegated_calls(&root).await;
    let child = child_call.source.session.clone();
    root_step2.complete("spawned worker");
    f.finished(&root_step2.source).await;

    child_call.tool(
        "child-inspect-parent",
        json!({"action":"inspect","target":"parent"}),
    );
    let child_call = f.next(&child).await;
    let parent_view = child_call.last_tool_result();
    assert_eq!(parent_view["session_id"], json!(root.session_id));
    assert_eq!(parent_view["status"], "idle");
    assert!(parent_view["history"]["items"].is_array());

    child_call.tool(
        "child-inspect-self",
        json!({"action":"inspect","target":"self"}),
    );
    let child_call = f.next(&child).await;
    let self_view = child_call.last_tool_result();
    assert_eq!(self_view["session_id"], json!(child.session_id));
    assert_eq!(self_view["status"], "running");
    assert_eq!(
        self_view["activity"]["active_turn_id"],
        json!(child_call.source.turn.turn_id)
    );
    child_call.tool(
        "child-local-alias",
        json!({"action":"send","target":"worker","text":"not routed"}),
    );
    let child_call = f.next(&child).await;
    assert_eq!(
        child_call.last_tool_result()["error"]["code"],
        FaultKind::SessionInputInvalid.code()
    );

    child_call.tool(
        "child-send-self",
        json!({"action":"send","target":child.session_id,"text":"not routed"}),
    );
    let child_call = f.next(&child).await;
    assert_eq!(
        child_call.last_tool_result()["error"]["code"],
        FaultKind::HostAccessForbidden.code()
    );

    child_call.complete("worker done");
    f.finished(&child_call.source).await;

    let root_call = f.next(&root).await;
    root_call.tool(
        "inspect-worker",
        json!({"action":"inspect","target":"worker"}),
    );
    let root_call = f.next(&root).await;
    let worker_view = root_call.last_tool_result();
    assert_eq!(worker_view["title"], "do work");
    assert_eq!(worker_view["last_outcome"], "completed");
    assert_eq!(worker_view["session_id"], json!(child.session_id));
    root_call.complete("all inspected");
    f.finished(&root_call.source).await;
}

#[tokio::test]
async fn settled_alias_cannot_be_stolen_and_routes_to_the_original_session() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    f.send(&root, "reuse a settled Session");
    f.next(&root).await.tool(
        "dispatch-first",
        json!({"action":"create","alias":"worker","text":"first task"}),
    );
    let (parent, first) = f.delegated_calls(&root).await;
    let worker = first.source.session.clone();
    let first_id = parent.last_tool_result()["task_message_id"].clone();
    parent.complete("first dispatched");
    f.finished(&parent.source).await;
    first.complete("first settled");
    let notified = f.next(&root).await;
    notified.tool(
        "reject-conflict",
        json!({"action":"create","alias":"worker"}),
    );
    let parent = f.next(&root).await;
    assert_eq!(
        parent.last_tool_result()["error"]["code"],
        FaultKind::SessionInputInvalid.code()
    );
    assert_eq!(
        f.host
            .sessions(
                &f.connection.caller(),
                &AgentRef {
                    host_id: parent.source.host_id.clone(),
                    agent_id: root.agent_id.clone()
                }
            )
            .unwrap()
            .len(),
        2
    );
    parent.tool(
        "dispatch-second",
        json!({"action":"delegate","target":"worker","text":"second task"}),
    );
    let (parent, second) = f.delegated_calls(&root).await;
    assert_eq!(second.source.session, worker);
    let second_id = parent.last_tool_result()["task_message_id"].clone();
    assert_ne!(first_id, second_id);
    parent.tool(
        "inspect-activity",
        json!({"action":"inspect","target":"overview"}),
    );
    let parent = f.next(&root).await;
    let view = parent.last_tool_result();
    assert_eq!(view["aliases"]["worker"], json!(worker.session_id));
    let rows = view["outgoing"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for (id, status) in [(&first_id, "completed"), (&second_id, "running")] {
        let row = rows
            .iter()
            .find(|row| &row["task_message_id"] == id)
            .unwrap();
        assert_eq!(row["execution"]["status"], status);
        assert_eq!(row["target"], json!(worker));
    }
    parent.tool(
        "inspect-current",
        json!({"action":"inspect","target":"worker"}),
    );
    let parent = f.next(&root).await;
    assert_eq!(
        parent.last_tool_result()["activity"]["active_turn_id"],
        json!(second.source.turn.turn_id)
    );
    parent.tool(
        "wait-current",
        json!({"action":"wait","targets":["worker"],"timeout_ms":0}),
    );
    let parent = f.next(&root).await;
    assert_eq!(parent.last_tool_result()["status"], "timed_out");
    parent.tool("send-current",json!({"action":"send","target":"worker","text":"follow-up on second task","mode":"follow_up"}));
    let parent = f.next(&root).await;
    assert_eq!(
        parent.last_tool_result()["session_id"],
        json!(worker.session_id)
    );
    parent.complete("second dispatched");
    f.finished(&parent.source).await;
    second.complete("second reply");
    let (notified, follow_up) = f.delegated_calls(&root).await;
    assert_eq!(follow_up.source.session, worker);
    assert!(follow_up.capability.active_delegation_context().is_none());
    follow_up.complete("ordinary follow-up reply");
    f.finished(&follow_up.source).await;
    notified.tool(
        "inspect-latest-settled",
        json!({"action":"inspect","target":"worker"}),
    );
    let notified = f.next(&root).await;
    assert_eq!(
        notified.last_tool_result()["session_id"],
        json!(worker.session_id)
    );
    notified.complete("current result received");
    f.finished(&notified.source).await;
    assert!(
        f.calls.try_recv().is_err(),
        "ordinary follow-up must not trigger a handoff"
    );
}
