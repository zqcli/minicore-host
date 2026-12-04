//! Production owner/agent-tool pagination with an explicitly simulated model.
#[path = "support/gated_host.rs"]
mod gated_host;
use gated_host::Fixture;
use minicore_host_protocol::*;
use serde_json::json;

async fn agent(f: &Fixture) -> SessionRef {
    let mut config = AgentConfig::default();
    config.session_defaults.tools = vec![ToolBinding {
        name: "agent".into(),
    }];
    config.session_defaults.execution.compaction.enabled = false;
    let receipt = f
        .host
        .create_agent_async(
            &f.connection.caller(),
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "history paging".into(),
                mode: StorageMode::Memory,
                config,
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    }
}

#[tokio::test]
async fn inspect_budget_continuations_return_every_record_in_requested_order() {
    let mut f = Fixture::new();
    let target = agent(&f).await;
    for index in 0..8 {
        f.send(
            &target,
            &format!("input {index}: {}", "x".repeat(20 * 1024)),
        );
        let call = f.next(&target).await;
        call.complete("done");
        f.finished(&call.source).await;
    }
    let expected = f
        .host
        .history_read(
            &f.connection.caller(),
            &target,
            &HistoryReadRequest {
                direction: HistoryDirection::Forward,
                cursor: None,
                limit: 50,
            },
        )
        .await
        .unwrap()
        .data;
    assert!(expected.next_cursor.is_none());
    let expected_positions = expected
        .items
        .iter()
        .map(|item| item.position)
        .collect::<Vec<_>>();

    let observer = agent(&f).await;
    f.send(&observer, "inspect the other session");
    let mut call = f.next(&observer).await;
    for (direction, limit, default_page) in [
        (HistoryDirection::Forward, 50, false),
        (HistoryDirection::Forward, 12, false),
        (HistoryDirection::Backward, 50, false),
        (HistoryDirection::Backward, 12, false),
        (HistoryDirection::Backward, 6, true),
    ] {
        let mut cursor = None;
        let mut seen = Vec::new();
        let mut pages = 0;
        loop {
            let mut request = json!({
                "action": "inspect",
                "target": { "kind": "session", "agent_id": target.agent_id, "session_id": target.session_id },
                "include_output": true,
            });
            if !default_page || pages != 0 {
                request["history_page"] =
                    json!({ "direction": direction, "cursor": cursor, "limit": limit });
            }
            call.tool(&format!("history-{direction:?}-{limit}-{pages}"), request);
            call = f.next(&observer).await;
            let result = call.last_tool_result();
            let history = &result["data"]["history"];
            let positions = history["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| item["position"].as_u64().unwrap())
                .collect::<Vec<_>>();
            assert!(!positions.is_empty());
            assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
            assert_eq!(history["upper_bound"], expected.upper_bound);
            if pages == 0 {
                assert_eq!(history["truncated"], true);
                assert!(positions.len() < limit as usize);
            }
            if direction == HistoryDirection::Forward {
                seen.extend(positions);
            } else {
                seen.splice(0..0, positions);
            }
            pages += 1;
            assert!(pages <= expected.items.len(), "cursor must make progress");
            cursor = history["next_cursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                break;
            }
        }
        assert!(pages > 1);
        assert_eq!(seen, expected_positions, "{direction:?}, limit={limit}");
    }
    call.complete("inspection done");
    f.finished(&call.source).await;
}
