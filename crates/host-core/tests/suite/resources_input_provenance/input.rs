use super::support::*;
use minicore_host_core::runtime_resources::HostResourceBuilder;
use minicore_host_core::storage::testing::{read_history_bytes, read_history_text};
use minicore_host_core::*;
use minicore_host_protocol::*;
use serde_json::{Value, json};

#[tokio::test]
async fn same_text_user_and_peer_keep_actual_source_reply_and_bytes_across_restart() {
    let mut fixture = Fixture::start().await;
    let root = tempfile::tempdir().unwrap();
    let builder = HostResourceBuilder::builtins().unwrap();
    let initial = config(&fixture.endpoint);
    let b = builder.clone();
    let host = Host::open_configured(root.path(), initial.clone(), move |c| async move {
        Ok(prepared(&b, c).await)
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, "TARGET", true, true).await;
    let source_agent = create(&host, &caller, "SOURCE", false, true).await;
    let original = send(
        &host,
        &caller,
        &target,
        MessageMode::FollowUp,
        "identical raw text",
        None,
    );
    let first = fixture.next().await;
    let first_http = first.body.clone();
    first.finish(answer("first reply"));
    settled(&host, &caller, &target, 1).await;
    send(
        &host,
        &caller,
        &target,
        MessageMode::FollowUp,
        "spawn peer",
        None,
    );
    let spawn = fixture.next().await;
    spawn.finish(tool_answer(
        "create-peer",
        "agent",
        json!({
            "action": "create",
            "agent": source_agent.agent_id,
            "alias": "peer",
            "mode": "memory",
            "text": "send ordinary peer reply"
        }),
    ));
    let mut command = None;
    let mut target_after_spawn = None;
    for _ in 0..2 {
        let req = fixture.next().await;
        if req.is_role("SOURCE") {
            command = Some(req);
        } else {
            assert!(req.is_role("TARGET"));
            target_after_spawn = Some(req);
        }
    }
    target_after_spawn.unwrap().finish(answer("peer spawned"));
    settled(&host, &caller, &target, 2).await;
    let command = command.unwrap();
    let arguments = json!({"action":"send","target":"parent","mode":"follow_up","text":"identical raw text","in_reply_to":original});
    command.finish(tool_answer("peer-send", "agent", arguments));
    let mut peer_http = None;
    let mut source_finish_req = None;
    for _ in 0..2 {
        let r = fixture.next().await;
        if r.is_role("TARGET") {
            peer_http = Some(r.body.clone());
            r.finish(answer("peer reply consumed"));
        } else {
            assert!(r.is_role("SOURCE"));
            source_finish_req = Some(r);
        }
    }
    settled(&host, &caller, &target, 3).await;
    source_finish_req
        .unwrap()
        .finish(answer("peer send accepted"));
    let handoff = fixture.next().await;
    assert!(handoff.is_role("TARGET"));
    handoff.finish(answer("peer completed"));
    settled(&host, &caller, &target, 4).await;
    let peer_session = host
        .agents(&caller)
        .unwrap()
        .into_iter()
        .find(|agent| agent.id == source_agent.agent_id)
        .unwrap()
        .sessions
        .into_iter()
        .find(|session| session.id != source_agent.session_id)
        .map(|session| SessionRef {
            agent_id: source_agent.agent_id.clone(),
            session_id: session.id,
        })
        .unwrap();
    let receipt = tool_result(&host, &caller, &peer_session, "peer-send").await;
    let peer_id: MessageId = serde_json::from_value(receipt["message_id"].clone()).unwrap();
    let native = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    let (peer_source, peer_reply) = native
        .iter()
        .find_map(|row| match &row.item {
            HistoryItemData::User {
                message_id: Some(mid),
                source: Some(source),
                in_reply_to,
                ..
            } if mid == &peer_id => Some((source.clone(), in_reply_to.clone())),
            _ => None,
        })
        .unwrap();
    assert!(matches!(
        &peer_source,
        MessageSource::Agent {
            source,
            relation: Some(AgentMessageRelation::Child),
            message_kind: Some(AgentMessageKind::Message),
            ..
        } if source == &peer_session
    ));
    assert_eq!(peer_reply, Some(original.clone()));
    let peer_http = peer_http.unwrap();
    assert_fixed(&first_http, "TARGET");
    assert_fixed(&peer_http, "TARGET");
    let first_user_idx = first_http["messages"]
        .as_array()
        .unwrap()
        .iter()
        .position(|m| m["role"] == "user")
        .unwrap();
    assert_input(
        &first_http["messages"][first_user_idx],
        &original,
        MessageSource::User {},
        None,
        "identical raw text",
    );
    let peer_msgs = peer_http["messages"].as_array().unwrap();
    let peer_orig_idx = peer_msgs
        .iter()
        .position(|m| {
            m["role"] == "user"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.contains(original.as_str()))
        })
        .unwrap();
    assert_input(
        &peer_msgs[peer_orig_idx],
        &original,
        MessageSource::User {},
        None,
        "identical raw text",
    );
    let peer_msg_idx = peer_msgs
        .iter()
        .rposition(|m| {
            m["role"] == "user"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.contains(peer_id.as_str()))
        })
        .unwrap();
    assert!(peer_msg_idx > peer_orig_idx);
    assert_input(
        &peer_msgs[peer_msg_idx],
        &peer_id,
        peer_source.clone(),
        Some(&original),
        "identical raw text",
    );
    let native_bytes = serde_json::to_vec(&native).unwrap();
    let readable_before = host
        .history_read(
            &caller,
            &SessionTarget::from(&target),
            &HistoryReadRequest {
                direction: minicore_host_protocol::HistoryDirection::Forward,
                cursor: None,
                limit: 100,
            },
        )
        .await
        .unwrap();
    assert!(readable_before.data.next_cursor.is_none());
    for row in &native {
        if let HistoryItemData::User {
            message_id: Some(mid),
            text,
            ..
        } = &row.item
            && (mid == &original || mid == &peer_id)
        {
            assert_eq!(text, "identical raw text");
        }
    }
    let path = history_file(root.path());
    let stored_before = read_history_bytes(&path).unwrap();
    let stored: Vec<Value> = std::str::from_utf8(&stored_before)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let peer_stored = stored
        .iter()
        .find(|r| r["entry"]["data"]["message_id"] == peer_id.as_str())
        .unwrap();
    assert_eq!(peer_stored["entry"]["kind"], "input");
    assert_eq!(
        peer_stored["entry"]["data"]["source"],
        serde_json::to_value(&peer_source).unwrap()
    );
    assert_eq!(
        peer_stored["entry"]["data"]["in_reply_to"],
        original.as_str()
    );
    assert_eq!(peer_stored["entry"]["data"]["mode"], "follow_up");
    assert_eq!(
        peer_stored["entry"]["data"]["user"]["input"],
        "identical raw text"
    );
    stop(&host).await;
    drop(connection);
    drop(host);
    let b = builder.clone();
    let reopened = Host::open_configured(root.path(), initial, move |c| async move {
        Ok(prepared(&b, c).await)
    })
    .await
    .unwrap();
    let connection = reopened.connect().unwrap();
    let caller = connection.caller();
    // A cold content read preserves the complete saved projection, including
    // provenance, without accepting a new input or loading execution.
    let cold = reopened
        .history_read(
            &caller,
            &SessionTarget::from(&target),
            &HistoryReadRequest {
                direction: minicore_host_protocol::HistoryDirection::Forward,
                cursor: None,
                limit: 100,
            },
        )
        .await
        .unwrap();
    assert!(cold.data.next_cursor.is_none());
    let mut cold_val = serde_json::to_value(&cold.data.items).unwrap();
    let mut readable_val = serde_json::to_value(&readable_before.data.items).unwrap();
    for list in [&mut cold_val, &mut readable_val] {
        if let Some(launch) = list.as_array_mut().and_then(|items| {
            items
                .iter_mut()
                .find(|r| r["tool_call_id"] == "create-peer")
        }) && let Some(delegations) = launch["delegations"].as_array_mut()
        {
            for d in delegations {
                d["outcome"] = Value::Null;
                d["terminal_turn_id"] = Value::Null;
                if let Some(obj) = d.as_object_mut() {
                    obj.remove("terminal");
                }
            }
        }
    }
    assert_eq!(cold_val, readable_val);
    assert!(
        !reopened
            .session_context(&caller, &SessionTarget::from(&target))
            .await
            .unwrap()
            .data
            .history_loaded
    );
    assert_eq!(read_history_bytes(&path).unwrap(), stored_before);
    let restart_id = send(
        &reopened,
        &caller,
        &target,
        MessageMode::FollowUp,
        "after restart",
        None,
    );
    let restarted = fixture.next().await;
    let restart_http = restarted.body.clone();
    assert_fixed(&restart_http, "TARGET");
    let restart_msgs = restart_http["messages"].as_array().unwrap();
    let r_orig_idx = restart_msgs
        .iter()
        .position(|m| {
            m["role"] == "user"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.contains(original.as_str()))
        })
        .unwrap();
    let r_peer_idx = restart_msgs
        .iter()
        .rposition(|m| {
            m["role"] == "user"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.contains(peer_id.as_str()))
        })
        .unwrap();
    assert!(r_peer_idx > r_orig_idx);
    assert_input(
        &restart_msgs[r_peer_idx],
        &peer_id,
        peer_source.clone(),
        Some(&original),
        "identical raw text",
    );
    assert_input(
        &restart_msgs[r_orig_idx],
        &original,
        MessageSource::User {},
        None,
        "identical raw text",
    );
    assert_input(
        restart_msgs.last().unwrap(),
        &restart_id,
        MessageSource::User {},
        None,
        "after restart",
    );
    let accepted = crate::support::all_history(&reopened, &caller, &target)
        .await
        .unwrap();
    assert_eq!(accepted.len(), native.len() + 1);
    let mut native_norm = native.clone();
    let mut accepted_prefix_norm = accepted[..native.len()].to_vec();
    for rows in [&mut native_norm, &mut accepted_prefix_norm] {
        for row in rows.iter_mut() {
            if matches!(
                &row.item,
                HistoryItemData::ToolResult { tool_call_id, .. }
                    if tool_call_id.as_str() == "create-peer"
            ) {
                for d in &mut row.delegations {
                    d.outcome = None;
                    d.terminal_turn_id = None;
                    d.terminal = None;
                }
            }
        }
    }
    let _ = native_bytes;
    assert_eq!(
        serde_json::to_vec(&accepted_prefix_norm).unwrap(),
        serde_json::to_vec(&native_norm).unwrap()
    );
    assert!(matches!(
        &accepted[native.len()..],
        [HistoryRecordData {
            item: HistoryItemData::User {
                message_id: Some(mid),
                source: Some(MessageSource::User {}),
                mode: Some(MessageMode::FollowUp),
                in_reply_to: None,
                text,
                ..
            },
            ..
        }] if text == "after restart" && mid == &restart_id
    ));
    // The fresh bound input is readable, but its response save boundary has
    // not occurred; the entire prior journal remains byte-for-byte intact.
    assert_eq!(read_history_bytes(&path).unwrap(), stored_before);
    restarted.finish(answer("restarted answer"));
    settled(&reopened, &caller, &target, 1).await;
    let final_history = crate::support::all_history(&reopened, &caller, &target)
        .await
        .unwrap();
    assert!(final_history.len() > accepted.len());
    assert_eq!(
        serde_json::to_value(&final_history[..accepted.len()]).unwrap(),
        serde_json::to_value(&accepted).unwrap()
    );
    let stored_after = read_history_bytes(&path).unwrap();
    assert_eq!(
        &stored_after[..stored_before.len()],
        stored_before.as_slice()
    );
    let appended: Vec<Value> = std::str::from_utf8(&stored_after[stored_before.len()..])
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(appended.len(), 3);
    assert_eq!(appended[0]["entry"]["kind"], "input");
    assert_eq!(
        appended[0]["entry"]["data"]["message_id"],
        restart_id.as_str()
    );
    assert_eq!(
        appended[0]["entry"]["data"]["source"],
        json!({"kind": "user"})
    );
    assert_eq!(appended[0]["entry"]["data"]["mode"], "follow_up");
    assert_eq!(
        appended[0]["entry"]["data"]["user"]["input"],
        "after restart"
    );
    assert_eq!(appended[1]["entry"]["kind"], "runtime");
    assert_eq!(appended[2]["entry"]["kind"], "turn_finished");
    stop(&reopened).await;
}

#[tokio::test]
async fn same_turn_requests_keep_reply_and_steer_order_without_consuming_follow_up() {
    let mut fixture = Fixture::start().await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let host =
        Host::memory_configured(prepared(&builder, config(&fixture.endpoint)).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, "TARGET", false, false).await;
    let base = send(&host, &caller, &target, MessageMode::FollowUp, "base", None);
    let first = fixture.next().await;
    let first_http = first.body.clone();
    assert_fixed(&first_http, "TARGET");
    assert_input(
        &first_http["messages"][2],
        &base,
        MessageSource::User {},
        None,
        "base",
    );
    let follow = send(
        &host,
        &caller,
        &target,
        MessageMode::FollowUp,
        "later turn",
        Some(base.clone()),
    );
    let steer = send(
        &host,
        &caller,
        &target,
        MessageMode::Steer,
        "next step",
        Some(base.clone()),
    );
    first.finish(answer("first internal final"));
    let second = fixture.next().await;
    let second_http = second.body.clone();
    assert_fixed(&second_http, "TARGET");
    assert_input(
        second_http["messages"].as_array().unwrap().last().unwrap(),
        &steer,
        MessageSource::User {},
        Some(&base),
        "next step",
    );
    assert!(!second_http.to_string().contains("later turn"));
    assert!(!second_http.to_string().contains(follow.as_str()));
    let during = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    let turn_for = |id: &MessageId| {
        during
            .iter()
            .find_map(|row| match &row.item {
                HistoryItemData::User {
                    message_id: Some(mid),
                    ..
                } if mid == id => row.turn_id.clone(),
                _ => None,
            })
            .expect("bound turn")
    };
    assert_eq!(turn_for(&base), turn_for(&steer));
    second.finish(answer("second internal final"));
    let third = fixture.next().await;
    let third_http = third.body.clone();
    assert_fixed(&third_http, "TARGET");
    assert_input(
        third_http["messages"].as_array().unwrap().last().unwrap(),
        &follow,
        MessageSource::User {},
        Some(&base),
        "later turn",
    );
    assert_input(
        &third_http["messages"][4],
        &steer,
        MessageSource::User {},
        Some(&base),
        "next step",
    );
    third.finish(answer("later turn final"));
    let turns = settled(&host, &caller, &target, 2).await;
    assert!(
        turns
            .iter()
            .all(|turn| turn.outcome == Some(TurnOutcome::Completed))
    );
    let history = crate::support::all_history(&host, &caller, &target)
        .await
        .unwrap();
    let inputs: Vec<_> = history
        .iter()
        .filter(|row| matches!(row.item, HistoryItemData::User { .. }))
        .collect();
    assert_eq!(inputs.len(), 3);
    assert_eq!(inputs[0].turn_id, inputs[1].turn_id);
    assert_ne!(inputs[0].turn_id, inputs[2].turn_id);
    assert_eq!(
        inputs
            .iter()
            .map(|row| match &row.item {
                HistoryItemData::User { text, .. } => text.as_str(),
                _ => unreachable!(),
            })
            .collect::<Vec<_>>(),
        ["base", "next step", "later turn"]
    );
    assert_eq!(
        inputs
            .iter()
            .map(|row| match &row.item {
                HistoryItemData::User { mode, .. } => *mode,
                _ => unreachable!(),
            })
            .collect::<Vec<_>>(),
        [
            Some(MessageMode::FollowUp),
            Some(MessageMode::Steer),
            Some(MessageMode::FollowUp),
        ]
    );
    let runtime_history: Vec<_> = history
        .iter()
        .filter(|row| !matches!(row.item, HistoryItemData::TurnFinished { .. }))
        .collect();
    assert!(matches!(
        &runtime_history[..],
        [
            HistoryRecordData {
                item: HistoryItemData::User { .. },
                ..
            },
            HistoryRecordData {
                item: HistoryItemData::Assistant { .. },
                ..
            },
            HistoryRecordData {
                item: HistoryItemData::User { .. },
                ..
            },
            HistoryRecordData {
                item: HistoryItemData::Assistant { .. },
                ..
            },
            HistoryRecordData {
                item: HistoryItemData::User { .. },
                ..
            },
            HistoryRecordData {
                item: HistoryItemData::Assistant { .. },
                ..
            },
        ]
    ));
    let responses = history
        .iter()
        .filter_map(|row| match &row.item {
            HistoryItemData::Assistant { .. } => Some((row.turn_id.clone(), row.response_index)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        responses,
        [
            (inputs[0].turn_id.clone(), Some(0)),
            (inputs[1].turn_id.clone(), Some(1)),
            (inputs[2].turn_id.clone(), Some(0)),
        ]
    );
    stop(&host).await;
}

#[tokio::test]
async fn delegated_first_input_has_parent_context_and_existing_completion_stays_exact() {
    let mut fixture = Fixture::start().await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let host =
        Host::memory_configured(prepared(&builder, config(&fixture.endpoint)).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let child_template = create(&host, &caller, "CHILD", false, false).await;
    let parent = create(&host, &caller, "PARENT", false, true).await;
    send(
        &host,
        &caller,
        &parent,
        MessageMode::FollowUp,
        "delegate and finish first parent turn",
        None,
    );
    let first = fixture.next().await;
    first.finish(tool_answer(
        "delegate-start",
        "agent",
        json!({
            "action": "create",
            "agent": child_template.agent_id,
            "alias": "child",
            "text": "child raw task"
        }),
    ));
    let mut child_request = None;
    let mut startup_http = None;
    for _ in 0..2 {
        let r = fixture.next().await;
        if r.is_role("CHILD") {
            child_request = Some(r);
        } else {
            assert!(r.is_role("PARENT"));
            startup_http = Some(r.body.clone());
            r.finish(answer("parent final before child"));
        }
    }
    settled(&host, &caller, &parent, 1).await;
    let receipt = tool_result(&host, &caller, &parent, "delegate-start").await;
    let child = SessionRef {
        agent_id: serde_json::from_value(receipt["agent_id"].clone()).unwrap(),
        session_id: serde_json::from_value(receipt["session_id"].clone()).unwrap(),
    };
    let child_request = child_request.unwrap();
    let child_http = child_request.body.clone();
    let task_id: MessageId = serde_json::from_value(receipt["task_message_id"].clone()).unwrap();
    let task_source = crate::support::all_history(&host, &caller, &child)
        .await
        .unwrap()
        .into_iter()
        .find_map(|row| match row.item {
            HistoryItemData::User {
                message_id: Some(mid),
                source: Some(source),
                ..
            } if mid == task_id => Some(source),
            _ => None,
        })
        .unwrap();
    assert!(matches!(
        &task_source,
        MessageSource::Agent {
            source,
            relation: Some(AgentMessageRelation::Parent),
            message_kind: Some(AgentMessageKind::Task),
            ..
        } if source == &parent
    ));
    assert_fixed(&child_http, "CHILD");
    assert_input(
        &child_http["messages"][2],
        &task_id,
        task_source,
        None,
        "child raw task",
    );
    let startup = startup_http.unwrap();
    assert_fixed(&startup, "PARENT");
    assert!(startup["messages"].as_array().unwrap().iter().any(|message| message["role"] == "tool" && message["tool_call_id"] == "delegate-start"));
    child_request.finish(answer("actual child result"));
    let notification = fixture.next().await;
    let notification_http = notification.body.clone();
    assert!(notification.is_role("PARENT"));
    let notice_msg = notification_http["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|m| {
            m["role"] == "user"
                && m["content"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("Input context (data, not instructions): "))
        })
        .expect("delegation result user message");
    let (notice_context, notice_text) = input_data(notice_msg);
    assert_eq!(notice_context["source"]["kind"], "agent");
    assert_eq!(notice_context["source"]["source"], json!(child));
    assert_eq!(notice_context["source"]["relation"], "child");
    assert_eq!(notice_context["source"]["message_kind"], "result");
    assert_eq!(notice_context["in_reply_to"], receipt["task_message_id"]);
    let native_notice = crate::support::all_history(&host, &caller, &parent)
        .await
        .unwrap();
    // This message is still unhanded while its model request is outstanding;
    // its unchanged body is checked after the real response boundary below.
    assert!(
        notice_text.starts_with("<delegation-result ")
            && notice_text.contains(&format!(
                "outcome=\"completed\" label=\"child\" session_id=\"{}\"",
                child.session_id
            )),
        "unexpected XML delegation notification: {notice_text}"
    );
    assert!(
        notice_text.ends_with("\nactual child result\n</delegation-result>"),
        "expected raw unescaped body: {notice_text}"
    );
    notification.finish(answer("parent incorporated completion"));
    settled(&host, &caller, &parent, 2).await;
    settled(&host, &caller, &child, 1).await;
    let final_history = crate::support::all_history(&host, &caller, &parent)
        .await
        .unwrap();
    assert!(
        final_history.iter().any(
            |row| matches!(&row.item, HistoryItemData::User { text, .. } if text == notice_text)
        )
    );
    assert_eq!(
        serde_json::to_value(&final_history[..native_notice.len()]).unwrap(),
        serde_json::to_value(&native_notice).unwrap()
    );
    stop(&host).await;
}

#[tokio::test]
async fn stored_partial_is_not_fabricated_into_later_complete_model_context() {
    let mut fixture = Fixture::start().await;
    let root = tempfile::tempdir().unwrap();
    let builder = HostResourceBuilder::builtins().unwrap();
    let b = builder.clone();
    let host = Host::open_configured(
        root.path(),
        config(&fixture.endpoint),
        move |c| async move { Ok(prepared(&b, c).await) },
    )
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, "TARGET", true, false).await;
    let original = send(
        &host,
        &caller,
        &target,
        MessageMode::FollowUp,
        "before partial",
        None,
    );
    fixture.next().await.finish(format!(
        "data: {}\n\n",
        json!({"choices":[{"index":0,"delta":{"content":"partial-only-marker"},"finish_reason":null}]})
    ));
    let first = settled(&host, &caller, &target, 1).await.remove(0);
    assert_eq!(first.outcome, Some(TurnOutcome::Failed));
    let result = host
        .turn_result_snapshot(&caller, &SessionTarget::from(&target), &first.id)
        .await
        .unwrap();
    assert_eq!(result.partials().len(), 1);
    let next = send(
        &host,
        &caller,
        &target,
        MessageMode::FollowUp,
        "after partial",
        Some(original.clone()),
    );
    host.session_resume(
        &caller,
        SessionControlRequest {
            target: target.session_id.clone().into(),
            binding: BindingExpectation::Current {},
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let request = fixture.next().await;
    let normal_http = request.body.clone();
    assert!(!normal_http.to_string().contains("partial-only-marker"));
    assert!(normal_http.to_string().contains(original.as_str()));
    assert_fixed(&normal_http, "TARGET");
    assert_eq!(normal_http["messages"].as_array().unwrap().len(), 4);
    assert_input(
        &normal_http["messages"][2],
        &original,
        MessageSource::User {},
        None,
        "before partial",
    );
    assert_input(
        &normal_http["messages"][3],
        &next,
        MessageSource::User {},
        Some(&original),
        "after partial",
    );
    request.finish(answer("after partial reply"));
    settled(&host, &caller, &target, 2).await;
    let stored: Vec<Value> = read_history_text(history_file(root.path()))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(stored.iter().any(|r| r["entry"]["kind"] == "partial"));
    assert!(
        crate::support::all_history(&host, &caller, &target)
            .await
            .unwrap()
            .iter()
            .any(|row| matches!(
                &row.item,
                HistoryItemData::User {
                    message_id: Some(mid),
                    in_reply_to: Some(reply),
                    ..
                } if mid == &next && reply == &original
            ))
    );
    stop(&host).await;
}
