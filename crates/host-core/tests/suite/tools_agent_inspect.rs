//! Real-owner `agent` inspect coverage for `team` (including `available_agents`
//! and `available_models`), `self`, `parent`, and `member`.
use crate::support::gated_host::Fixture;
use minicore_host_core::{HostConfig, ModelSettings, ProviderSettings};
use minicore_host_protocol::*;
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[tokio::test]
async fn inspect_team_includes_available_agents_and_available_models_and_session_views() {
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
                default_session: None,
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
                default_session: None,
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

    // 1. `inspect` defaults to `"team"` and exposes both `available_agents` and `available_models`.
    root_call.tool("inspect-team", json!({"action":"inspect"}));
    root_call = f.next(&root).await;
    let team = root_call.last_tool_result();
    assert!(team["delegation_capacity"].is_object());
    assert_eq!(team["self"]["can_send"], false);
    let agents = team["available_agents"].as_array().unwrap();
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
    let models = team["available_models"].as_array().unwrap();
    assert!(
        !models.is_empty(),
        "available_models must be populated in inspect(target=\"team\"): {team}"
    );
    assert!(
        models.iter().any(|entry| entry == "openai/gpt-5"),
        "expected configured model in available_models: {team}"
    );

    // 2. Spawn a child member and verify `inspect` on `"self"`, `member`, and child's `"parent"`.
    root_call.tool(
        "spawn-worker",
        json!({"action":"create","member":"worker","text":"do work"}),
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
    assert_eq!(parent_view["can_send"], true);

    child_call.tool(
        "child-inspect-self",
        json!({"action":"inspect","target":"self"}),
    );
    let child_call = f.next(&child).await;
    let self_view = child_call.last_tool_result();
    assert_eq!(self_view["session_id"], json!(child.session_id));
    assert_eq!(self_view["member"], "worker");
    assert_eq!(self_view["can_send"], false);

    child_call.tool(
        "child-send-self",
        json!({"action":"send","member":"worker","text":"not routed"}),
    );
    let child_call = f.next(&child).await;
    assert_eq!(
        child_call.last_tool_result()["error"]["message"],
        "cannot send a message to yourself"
    );

    child_call.complete("worker done");
    f.finished(&child_call.source).await;

    let root_call = f.next(&root).await;
    root_call.tool(
        "inspect-member",
        json!({"action":"inspect","member":"worker"}),
    );
    let root_call = f.next(&root).await;
    let member_view = root_call.last_tool_result();
    assert_eq!(member_view["member"], "worker");
    assert_eq!(member_view["session_id"], json!(child.session_id));
    let _unused: BTreeMap<String, Value> = BTreeMap::new();
    root_call.complete("all inspected");
    f.finished(&root_call.source).await;
}

#[tokio::test]
async fn reused_member_handle_routes_only_to_the_current_entry() {
    let mut f = Fixture::new();
    let root = f.agent().await;
    let create = |text| json!({"action":"create","member":"worker","text":text});
    f.send(&root, "reuse a settled handle");
    f.next(&root)
        .await
        .tool("dispatch-first", create("first task"));
    let (parent, first) = f.delegated_calls(&root).await;
    let old = first.source.session.clone();
    parent.complete("first dispatched");
    f.finished(&parent.source).await;
    first.complete("first settled");

    let notified = f.next(&root).await;
    notified.tool("dispatch-second", create("second task"));
    let (parent, second) = f.delegated_calls(&root).await;
    let current = second.source.session.clone();
    assert_ne!(old, current);

    parent.tool(
        "inspect-roster",
        json!({"action":"inspect","target":"team"}),
    );
    let parent = f.next(&root).await;
    let team = parent.last_tool_result();
    let rows = team["members"].as_array().unwrap();
    for (session, can_send) in [(&old, false), (&current, true)] {
        let row = rows
            .iter()
            .find(|row| row["session_id"] == session.session_id.as_str())
            .unwrap();
        assert_eq!(row["member"], "worker");
        assert_eq!(row["can_send"], can_send);
    }
    assert_eq!(team["self"]["can_send"], false);
    parent.tool(
        "inspect-current",
        json!({"action":"inspect","member":"worker"}),
    );
    let parent = f.next(&root).await;
    assert_eq!(
        parent.last_tool_result()["session_id"],
        json!(current.session_id)
    );
    parent.tool(
        "wait-current",
        json!({"action":"wait","members":["worker"],"timeout_ms":1}),
    );
    let parent = f.next(&root).await;
    assert_eq!(parent.last_tool_result()["status"], "timed_out");

    parent.tool(
        "send-current",
        json!({"action":"send","member":"worker","text":"follow-up on second task","mode":"follow_up"}),
    );
    let parent = f.next(&root).await;
    assert_eq!(
        parent.last_tool_result()["session_id"],
        json!(current.session_id)
    );
    parent.complete("second dispatched");
    f.finished(&parent.source).await;
    second.complete("second reply");
    let follow_up = f.next(&current).await;
    follow_up.complete("follow-up reply");
    let notified = f.next(&root).await;
    notified.tool(
        "inspect-latest-settled",
        json!({"action":"inspect","member":"worker"}),
    );
    let notified = f.next(&root).await;
    assert_eq!(
        notified.last_tool_result()["session_id"],
        json!(current.session_id)
    );
    notified.complete("current result received");
    f.finished(&notified.source).await;
}
