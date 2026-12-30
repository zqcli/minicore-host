//! Production owner/agent-tool pagination with an explicitly simulated model.
use crate::support::gated_host::Fixture;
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
    let expected = crate::support::all_history(&f.host, &f.connection.caller(), &target)
        .await
        .unwrap();
    let expected_positions = expected
        .iter()
        .map(|item| item.position)
        .collect::<Vec<_>>();

    f.send(&target, "inspect own history backward across pages");
    let mut call = f.next(&target).await;
    let upper_before_inspect = f
        .host
        .history_read(
            &f.connection.caller(),
            &SessionTarget::from(&target),
            &HistoryReadRequest {
                anchor_turn_id: None,
                direction: HistoryDirection::Backward,
                cursor: None,
                limit: 1,
            },
        )
        .await
        .unwrap()
        .data
        .upper_bound;

    for (limit, default_page) in [(50, false), (12, false), (6, true)] {
        let mut cursor = None;
        let mut window = None;
        let mut seen = Vec::new();
        let mut pages = 0;
        loop {
            let mut request = json!({
                "action": "inspect",
                "target": "self",
            });
            if !default_page || pages != 0 {
                request["limit"] = json!(limit);
                if let Some(cursor_val) = &cursor {
                    request["cursor"] = json!(cursor_val);
                }
            }
            call.tool(&format!("history-{limit}-{pages}"), request);
            call = f.next(&target).await;
            let result = call.last_tool_result();
            let history = &result["history"];
            let positions = history["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| item["position"].as_u64().unwrap())
                .collect::<Vec<_>>();
            assert!(!positions.is_empty());
            assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
            let upper = history["upper_bound"].as_u64().unwrap();
            assert!(upper >= upper_before_inspect);
            assert_eq!(
                *window.get_or_insert(upper),
                upper,
                "continuations must preserve the initial window"
            );
            assert!(positions.iter().all(|position| *position < upper));
            seen.splice(0..0, positions);
            pages += 1;
            assert!(pages <= expected.len() + 10, "cursor must make progress");
            cursor = history["next_cursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                break;
            }
        }
        assert!(pages > 1);
        assert!(
            seen.windows(2).all(|pair| pair[0] < pair[1]),
            "no duplicates across page boundaries"
        );
        for pos in &expected_positions {
            assert!(
                seen.contains(pos),
                "missing expected position {pos} in {seen:?}"
            );
        }
    }
    call.complete("inspection done");
    f.finished(&call.source).await;
}
