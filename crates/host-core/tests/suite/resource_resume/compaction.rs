use super::*;

async fn finished_compaction(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> CompactionActivity {
    let mut states = host
        .session_states(caller, &SessionTarget::from(target))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = states.snapshot().unwrap().data;
            let ongoing = state
                .owned_work
                .compaction
                .as_ref()
                .is_some_and(|work| !work.state.finished());
            if !ongoing
                && let Some(activity) = host
                    .session_context(caller, &SessionTarget::from(target))
                    .await
                    .unwrap()
                    .data
                    .compaction
                && activity.state.finished()
            {
                return activity;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}

fn compaction_selection() -> Vec<ToolBinding> {
    // Legal caller order differs from Runtime's sorted declaration invariant.
    ["write", "read"]
        .map(|name| ToolBinding { name: name.into() })
        .into()
}
fn small_config(endpoint: &str) -> HostConfig {
    let mut config = config(endpoint);
    config.models[0].context_window = 4096;
    config.tools = compaction_selection();
    config
}
fn small_request(automatic: bool, workspace: &std::path::Path) -> AgentCreate {
    let mut request = request(
        compaction_selection(),
        Some(WorkspaceRef {
            path: workspace.to_str().unwrap().into(),
        }),
    );
    request.config.session_defaults.execution.compaction = CompactionSettings {
        enabled: automatic,
        trigger_percent: 50,
        target_percent: 20,
    };
    request
}
#[tokio::test]
async fn http_manual_compaction_uses_real_model_prompt_specs_without_a_turn_or_tool_binding() {
    let workspace = tempfile::tempdir().unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let mut server = Server::start(vec![
        (answer(&"recorded answer ".repeat(150)), None),
        (answer(&"second answer ".repeat(170)), None),
        (answer("Concise actual HTTP summary."), Some(gate.clone())),
        (answer("after summary"), None),
    ])
    .await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let host =
        Host::memory_configured(prepare(&builder, small_config(&server.endpoint), "key").await)
            .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let receipt = host
        .create_agent_async(&caller, small_request(false, workspace.path()))
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    for index in 0..2 {
        send(
            &host,
            &caller,
            &target,
            &format!("task {index} {}", "recorded task ".repeat(100)),
        );
        server.request().await;
        settled(&host, &caller, &target, index + 1).await;
    }
    let raw = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    host.session_pause(
        &caller,
        SessionControlRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let operation = OperationId::new().unwrap();
    let formed = host
        .session_compact(
            &caller,
            CompactRequest {
                target: target.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: operation.clone(),
            },
        )
        .unwrap();
    let utility = server.request().await;
    assert!(
        utility["messages"][0]["content"]
            .as_str()
            .unwrap()
            .starts_with("Summarize historical conversation data")
    );
    assert!(utility.get("tools").is_none());
    let turn_finished_count = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap()
        .iter()
        .filter(|row| matches!(row.item, HistoryItemData::TurnFinished { .. }))
        .count();
    assert_eq!(turn_finished_count, 2);
    send(
        &host,
        &caller,
        &target,
        "queued while HTTP utility is pending",
    );
    gate.add_permits(1);
    let activity = finished_compaction(&host, &caller, &target).await;
    assert!(matches!(
        activity.state,
        CompactionState::Finished {
            result: CompactionOutcome::Compacted { .. }
        }
    ));
    assert_eq!(activity.utility_usage.len(), 1);
    assert!(activity.utility_usage[0].completed);
    assert_eq!(activity.utility_usage[0].usage, None);
    let current_history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    assert_eq!(current_history.len(), raw.len() + 1);
    assert_eq!(
        serde_json::to_value(&current_history[..raw.len()]).unwrap(),
        serde_json::to_value(&raw).unwrap()
    );
    assert!(matches!(
        current_history.last().unwrap().item,
        HistoryItemData::Compaction { .. }
    ));
    let cancel = host
        .session_compact_cancel(
            &caller,
            CompactCancelRequest {
                target: target.session_id.clone().into(),
                binding: BindingExpectation::Current {},
                operation_id: OperationId::new().unwrap(),
                target_operation_id: operation.clone(),
            },
        )
        .unwrap();
    assert!(!cancel.result.cancel_claimed);
    assert_eq!(cancel.result.target.state, activity.state);
    assert!(!cancel.result.target.cancellation_requested);
    assert!(cancel.result.target.controller_revision > formed.result.controller_revision);
    host.session_resume(
        &caller,
        SessionControlRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let next = server.request().await;
    settled(&host, &caller, &target, 3).await;
    let messages = next["messages"].as_array().unwrap();
    assert!(
        messages[0]["content"]
            .as_str()
            .unwrap()
            .starts_with("<host_instructions>\nFRAMEWORK A\n")
    );
    assert_eq!(
        messages[1]["content"],
        "<role_instructions>\nROLE A\n</role_instructions>\n\n<agent_instructions>\nAGENT A\n</agent_instructions>"
    );
    assert!(messages.iter().any(|message| {
        message["content"]
            .as_str()
            .is_some_and(|text| text.starts_with("<compaction-summary>"))
    }));
    assert_eq!(next["tools"][0]["function"]["name"], "find_history");
    assert_eq!(next["tools"][1]["function"]["name"], "read");
    assert_eq!(next["tools"][2]["function"]["name"], "write");
}

#[tokio::test]
async fn http_automatic_compaction_runs_at_real_prompt_boundary_and_usage_stays_separate() {
    let workspace = tempfile::tempdir().unwrap();
    let mut server = Server::start(vec![
        (answer(&"recorded answer ".repeat(150)), None),
        (answer(&"second answer ".repeat(170)), None),
        (answer("Automatic HTTP summary."), None),
        (answer("third normal response"), None),
    ])
    .await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let host =
        Host::memory_configured(prepare(&builder, small_config(&server.endpoint), "key").await)
            .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let receipt = host
        .create_agent_async(&caller, small_request(true, workspace.path()))
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    };
    for index in 0..2 {
        send(
            &host,
            &caller,
            &target,
            &format!("task {index} {}", "recorded task ".repeat(100)),
        );
        let request = server.request().await;
        assert!(
            !request["messages"][0]["content"]
                .as_str()
                .unwrap()
                .starts_with("Summarize")
        );
        settled(&host, &caller, &target, index + 1).await;
    }
    send(
        &host,
        &caller,
        &target,
        "new protected input ".repeat(20).as_str(),
    );
    let utility = server.request().await;
    assert!(
        utility["messages"][0]["content"]
            .as_str()
            .unwrap()
            .starts_with("Summarize")
    );
    assert!(utility.get("tools").is_none());
    let request = server.request().await;
    let turns = settled(&host, &caller, &target, 3).await;
    assert!(
        request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"]
                .as_str()
                .is_some_and(|text| text.starts_with("<compaction-summary>")))
    );
    assert_eq!(turns.len(), 3);
    assert!(turns.iter().all(|turn| turn.requests == 1));
    let activity = finished_compaction(&host, &caller, &target).await;
    assert!(matches!(
        activity.source,
        CompactionSource::Automatic {
            response_index: 0,
            ..
        }
    ));
    assert_eq!(activity.utility_usage.len(), 1);
    assert!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .len()
            >= 6
    );
}
