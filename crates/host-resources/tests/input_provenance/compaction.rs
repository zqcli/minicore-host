use super::{base, support::*};
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_resources::HostResourceBuilder;
use minicore_host_runtime::HistoryItem;
use minicore_host_storage::testing::read_history_bytes;
use serde_json::{Value, json};
use std::sync::Arc;

async fn target(
    host: &Arc<Host>,
    caller: &CallerContext,
    persistent: bool,
    automatic: bool,
) -> SessionRef {
    let mut request = base::request(vec![], None);
    request.config.role.instructions = "TARGET".into();
    request.config.session_defaults.execution.compaction = CompactionSettings {
        enabled: automatic,
        trigger_percent: 50,
        target_percent: 20,
    };
    if persistent {
        request.mode = StorageMode::Persistent;
    }
    let receipt = host.create_agent_async(caller, request).await.unwrap();
    SessionRef {
        agent_id: receipt.agent_id.unwrap(),
        session_id: receipt.session_id.unwrap(),
    }
}

async fn peer_history(
    fixture: &mut Fixture,
    host: &Arc<Host>,
    caller: &CallerContext,
    target: &SessionRef,
) -> (MessageSource, MessageId, MessageId, String, Value) {
    let parent = create(host, caller, "SOURCE", false, true).await;
    let original = send(
        host,
        caller,
        target,
        MessageMode::FollowUp,
        &"user historical fact ".repeat(80),
        None,
    );
    let first = fixture.next().await;
    assert_fixed(&first.body, "TARGET");
    first.finish(answer(&"user answer ".repeat(150)));
    settled(host, caller, target, 1).await;
    send(
        host,
        caller,
        &parent,
        MessageMode::FollowUp,
        "send peer facts",
        None,
    );
    let command = fixture.next().await;
    assert_fixed(&command.body, "SOURCE");
    let peer_text = "peer historical fact ".repeat(100);
    command.finish(tool_answer("peer-to-summary", "agent", json!({
        "action": "send", "target": {"kind": "session", "agent_id": target.agent_id, "session_id": target.session_id},
        "text": peer_text, "in_reply_to": original,
    })));
    let mut peer_http = None;
    for _ in 0..2 {
        let request = fixture.next().await;
        if request.is_role("TARGET") {
            assert_fixed(&request.body, "TARGET");
            peer_http = Some(request.body.clone());
            request.finish(answer(&"retained last answer ".repeat(130)));
        } else {
            assert!(request.is_role("SOURCE"));
            request.finish(answer("peer facts sent"));
        }
    }
    settled(host, caller, target, 2).await;
    settled(host, caller, &parent, 1).await;
    let receipt = tool_result(host, caller, &parent, "peer-to-summary");
    let id: MessageId = serde_json::from_value(receipt["message_id"].clone()).unwrap();
    let peer_record = host.message(caller, target, &id).unwrap();
    assert!(matches!(
        &peer_record.source,
        MessageSource::Agent {
            source,
            relation: Some(AgentMessageRelation::External),
            message_kind: Some(AgentMessageKind::Message),
            ..
        } if source == &parent
    ));
    let peer_http = peer_http.unwrap();
    assert_input(
        &peer_http["messages"][4],
        &id,
        peer_record.source.clone(),
        Some(&original),
        &peer_text,
    );
    (peer_record.source, original, id, peer_text, peer_http)
}

#[tokio::test]
async fn manual_utility_and_uncovered_inputs_keep_provenance_and_persistent_marker_bytes() {
    let mut fixture = Fixture::start().await;
    let root = tempfile::tempdir().unwrap();
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut config = config(&fixture.endpoint);
    config.models[0].context_window = 4096;
    let b = builder.clone();
    let host = Host::open_configured(root.path(), config.clone(), move |c| async move {
        Ok(prepared(&b, c).await)
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = target(&host, &caller, true, false).await;
    let (peer_source, original, peer_id, peer_text, peer_http) =
        peer_history(&mut fixture, &host, &caller, &target).await;
    let recent = send(
        &host,
        &caller,
        &target,
        MessageMode::FollowUp,
        "recent task",
        Some(peer_id.clone()),
    );
    fixture.next().await.finish(answer("recent answer"));
    settled(&host, &caller, &target, 3).await;
    let raw_before = host.history(&caller, &target).unwrap();
    let native_bytes = serde_json::to_vec(&raw_before).unwrap();
    let path = history_file(root.path());
    let stored_before = read_history_bytes(&path).unwrap();
    host.session_compact(
        &caller,
        &target,
        CompactRequest {
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    let utility = fixture.next().await;
    let data = utility_data(&utility.body);
    let peer = utility_input(&data, &peer_id);
    assert_input(
        &peer,
        &peer_id,
        peer_source.clone(),
        Some(&original),
        &peer_text,
    );
    assert_eq!(
        peer, peer_http["messages"][4],
        "utility reuses the same per-item model projection"
    );
    assert!(
        !data.to_string().contains(recent.as_str()),
        "the retained suffix is outside coverage"
    );
    utility.finish(answer("Fixture summary of prior conversation."));
    let change = compacted(&host, &caller, &target).await;
    assert_eq!(
        serde_json::to_vec(&host.history(&caller, &target).unwrap()).unwrap(),
        native_bytes
    );
    let stored_after = read_history_bytes(&path).unwrap();
    assert_eq!(
        &stored_after[..stored_before.len()],
        stored_before.as_slice()
    );
    let marker: Value = serde_json::from_slice(&stored_after[stored_before.len()..]).unwrap();
    assert_eq!(marker["entry"]["kind"], "compaction");
    let marker_position = std::str::from_utf8(&stored_before).unwrap().lines().count() as u64;
    assert_eq!(
        marker["entry"]["data"],
        json!({
            "covered_items": 4,
            "source_position": marker_position,
            "summary": {"content": "Fixture summary of prior conversation."},
            "context_tokens": {
                "before_tokens": change.before_tokens,
                "after_tokens": change.after_tokens,
            },
        })
    );
    let fresh = send(
        &host,
        &caller,
        &target,
        MessageMode::FollowUp,
        "after compaction",
        Some(recent.clone()),
    );
    let normal = fixture.next().await;
    assert_fixed(&normal.body, "TARGET");
    assert_eq!(
        normal.body["messages"][2],
        json!({"role": "system", "content": "<compaction-summary>\nFixture summary of prior conversation.\n</compaction-summary>"})
    );
    assert_input(
        &normal.body["messages"][3],
        &recent,
        MessageSource::User,
        Some(&peer_id),
        "recent task",
    );
    assert_input(
        &normal.body["messages"][5],
        &fresh,
        MessageSource::User,
        Some(&recent),
        "after compaction",
    );
    assert!(!normal.body.to_string().contains(&peer_text));
    normal.finish(answer("after compaction reply"));
    settled(&host, &caller, &target, 4).await;
    let final_prefix = read_history_bytes(&path).unwrap();
    assert_eq!(&final_prefix[..stored_after.len()], stored_after.as_slice());
    stop(&host).await;
    drop(connection);
    drop(host);
    let b = builder.clone();
    let reopened = Host::open_configured(root.path(), config, move |c| async move {
        Ok(prepared(&b, c).await)
    })
    .await
    .unwrap();
    let connection = reopened.connect().unwrap();
    let caller = connection.caller();
    let restart = send(
        &reopened,
        &caller,
        &target,
        MessageMode::FollowUp,
        "after marker reload",
        Some(fresh.clone()),
    );
    let normal = fixture.next().await;
    assert_fixed(&normal.body, "TARGET");
    assert_input(
        &normal.body["messages"][3],
        &recent,
        MessageSource::User,
        Some(&peer_id),
        "recent task",
    );
    assert_input(
        &normal.body["messages"][5],
        &fresh,
        MessageSource::User,
        Some(&recent),
        "after compaction",
    );
    assert_input(
        &normal.body["messages"][7],
        &restart,
        MessageSource::User,
        Some(&fresh),
        "after marker reload",
    );
    assert_eq!(
        &read_history_bytes(&path).unwrap()[..final_prefix.len()],
        final_prefix.as_slice()
    );
    normal.finish(answer("marker reloaded"));
    settled(&reopened, &caller, &target, 1).await;
    let raw = reopened.history(&caller, &target).unwrap();
    assert_eq!(&raw[..raw_before.len()], raw_before.as_slice());
    assert_eq!(
        raw.iter()
            .filter(|item| matches!(item, HistoryItem::Summary(_)))
            .count(),
        0,
        "markers never rewrite native history"
    );
    stop(&reopened).await;
}

#[tokio::test]
async fn automatic_utility_uses_peer_projection_and_protects_actual_fresh_input() {
    let mut fixture = Fixture::start().await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut config = config(&fixture.endpoint);
    config.models[0].context_window = 4096;
    let host = Host::memory_configured(prepared(&builder, config).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = target(&host, &caller, false, true).await;
    let (peer_source, original, peer_id, peer_text, peer_http) =
        peer_history(&mut fixture, &host, &caller, &target).await;
    let before = host.history(&caller, &target).unwrap();
    let fresh = send(
        &host,
        &caller,
        &target,
        MessageMode::FollowUp,
        "automatic fresh input",
        Some(peer_id.clone()),
    );
    let utility = fixture.next().await;
    let data = utility_data(&utility.body);
    let peer = utility_input(&data, &peer_id);
    assert_input(&peer, &peer_id, peer_source, Some(&original), &peer_text);
    assert_eq!(peer, peer_http["messages"][4]);
    assert!(!data.to_string().contains(fresh.as_str()));
    assert!(!data.to_string().contains("automatic fresh input"));
    let accepted = host.history(&caller, &target).unwrap();
    assert_eq!(accepted.len(), before.len() + 1);
    assert_eq!(&accepted[..before.len()], before.as_slice());
    assert!(
        matches!(&accepted[before.len()..], [HistoryItem::User(user)]
        if user.input.as_text() == "automatic fresh input" && user.kind == minicore_host_runtime::UserMessageKind::Prompt)
    );
    let fresh_record = host.message(&caller, &target, &fresh).unwrap();
    assert_eq!(fresh_record.input.message_id, fresh);
    assert_eq!(fresh_record.source, MessageSource::User);
    assert_eq!(fresh_record.input.mode, MessageMode::FollowUp);
    assert_eq!(fresh_record.input.in_reply_to, Some(peer_id.clone()));
    utility.finish(answer("Automatic fixture summary."));
    let normal = fixture.next().await;
    assert_fixed(&normal.body, "TARGET");
    assert_eq!(
        normal.body["messages"][2],
        json!({"role": "system", "content": "<compaction-summary>\nAutomatic fixture summary.\n</compaction-summary>"})
    );
    assert_input(
        normal.body["messages"].as_array().unwrap().last().unwrap(),
        &fresh,
        MessageSource::User,
        Some(&peer_id),
        "automatic fresh input",
    );
    assert_eq!(host.history(&caller, &target).unwrap(), accepted);
    normal.finish(answer("after automatic compaction"));
    settled(&host, &caller, &target, 3).await;
    compacted(&host, &caller, &target).await;
    let finished = host.history(&caller, &target).unwrap();
    assert_eq!(finished.len(), accepted.len() + 1);
    assert_eq!(&finished[..accepted.len()], accepted.as_slice());
    assert!(matches!(finished.last(), Some(HistoryItem::Assistant(_))));
    assert_eq!(
        finished
            .iter()
            .filter(|item| matches!(item, HistoryItem::User(user)
        if user.input.as_text() == "automatic fresh input"))
            .count(),
        1
    );
    stop(&host).await;
}

#[tokio::test]
async fn custom_host_compaction_and_subagent_prompts_apply_to_real_requests() {
    let mut fixture = Fixture::start().await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut cfg = config(&fixture.endpoint);
    cfg.models[0].context_window = 4096;
    cfg.prompts.compaction = Some("CUSTOM COMPACTION SYSTEM PROMPT".into());
    cfg.prompts.compaction_continuation = Some("CUSTOM CONTINUATION DIRECTIVE".into());
    cfg.prompts.subagent = Some("CUSTOM SUBAGENT PROTOCOL".into());
    let host = Host::memory_configured(prepared(&builder, cfg).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();

    // 1. Custom compaction system prompt reaches the utility model call.
    let sess = target(&host, &caller, false, true).await;
    let (_peer_source, _original, peer_id, _peer_text, _peer_http) =
        peer_history(&mut fixture, &host, &caller, &sess).await;
    let _fresh = send(
        &host,
        &caller,
        &sess,
        MessageMode::FollowUp,
        "trigger custom compaction",
        Some(peer_id),
    );
    let utility = fixture.next().await;
    assert_eq!(
        utility.body["messages"][0],
        json!({"role": "system", "content": "CUSTOM COMPACTION SYSTEM PROMPT"})
    );
    utility.finish(answer("Custom summary."));
    fixture
        .next()
        .await
        .finish(answer("done after custom compaction"));
    settled(&host, &caller, &sess, 3).await;

    // 2. Custom subagent protocol reaches delegated child turns.
    let parent = create(&host, &caller, "PARENT", false, true).await;
    send(
        &host,
        &caller,
        &parent,
        MessageMode::FollowUp,
        "spawn child",
        None,
    );
    let parent_first = fixture.next().await;
    parent_first.finish(tool_answer(
        "spawn-custom",
        "agent",
        json!({"action": "create", "member": "helper", "text": "do work"}),
    ));
    let mut saw_custom_subagent = false;
    for _ in 0..2 {
        let req = fixture.next().await;
        let system_texts: Vec<&str> = req.body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["role"] == "system")
            .filter_map(|m| m["content"].as_str())
            .collect();
        if system_texts
            .contains(&"<subagent_protocol>\nCUSTOM SUBAGENT PROTOCOL\n</subagent_protocol>")
        {
            saw_custom_subagent = true;
            req.finish(answer("child finished"));
        } else {
            req.finish(answer("parent accepted"));
        }
    }
    assert!(saw_custom_subagent);
    fixture.next().await.finish(answer("parent received child"));
    stop(&host).await;
}

#[tokio::test]
async fn pinned_session_prefix_survives_reload_and_refreshes_on_manual_and_automatic_compaction() {
    let mut fixture = Fixture::start().await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut cfg = config(&fixture.endpoint);
    cfg.models[0].context_window = 4096;
    cfg.prompts.host = "FRAMEWORK A".into();
    let host = Host::memory_configured(prepared(&builder, cfg.clone()).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let host_id = host.info(&caller).unwrap().host_id;

    // Create one Agent with ROLE A + AGENT A and three existing Sessions:
    // 1. `manual_sess`: manual compaction refresh
    // 2. `auto_sess`: mid-turn automatic compaction refresh
    // 3. `override_sess`: explicit `session.update` overrides `instructions`
    let mut agent_req = base::request(vec![], None);
    agent_req.config.role.instructions = "ROLE A".into();
    agent_req.config.instructions = "AGENT A".into();
    agent_req.config.session_defaults.execution.compaction = CompactionSettings {
        enabled: false,
        trigger_percent: 50,
        target_percent: 20,
    };
    let updated_role = Role {
        instructions: "ROLE B".into(),
        ..agent_req.config.role.clone()
    };
    let created = host.create_agent_async(&caller, agent_req).await.unwrap();
    let agent_id = created.agent_id.unwrap();
    let agent_ref = AgentRef {
        host_id,
        agent_id: agent_id.clone(),
    };
    let manual_sess = SessionRef {
        agent_id: agent_id.clone(),
        session_id: created.session_id.unwrap(),
    };
    let auto_create = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: agent_ref.clone(),
                mode: None,
                overrides: Some(SessionOverrides(SessionConfigPatch {
                    execution: Some(ExecutionSettings {
                        compaction: CompactionSettings {
                            enabled: true,
                            trigger_percent: 50,
                            target_percent: 20,
                        },
                        ..ExecutionSettings::default()
                    }),
                    ..SessionConfigPatch::default()
                })),
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let auto_sess = SessionRef {
        agent_id: agent_id.clone(),
        session_id: auto_create.session_id.unwrap(),
    };
    let override_create = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: agent_ref.clone(),
                mode: None,
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let override_sess = SessionRef {
        agent_id: agent_id.clone(),
        session_id: override_create.session_id.unwrap(),
    };
    host.session_update(
        &caller,
        &override_sess,
        SessionUpdateRequest {
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: 0,
            changes: SessionUpdateChanges {
                title: NullablePatch::Unchanged,
                config: SessionConfigPatch {
                    instructions: Some("CUSTOM SESSION".into()),
                    ..SessionConfigPatch::default()
                },
            },
        },
    )
    .await
    .unwrap();

    // Warm up all three existing Sessions under FRAMEWORK A / ROLE A / AGENT A.
    for (sess, prompt_text, reply_text) in [
        (
            &manual_sess,
            "manual warmup ".repeat(80),
            "manual reply ".repeat(150),
        ),
        (
            &auto_sess,
            "auto warmup ".repeat(260),
            "auto reply ".repeat(420),
        ),
        (&override_sess, "short hi".to_owned(), "short ok".to_owned()),
    ] {
        send(
            &host,
            &caller,
            sess,
            MessageMode::FollowUp,
            &prompt_text,
            None,
        );
        let req = fixture.next().await;
        let text = req.body.to_string();
        assert!(text.contains("<host_instructions>\\nFRAMEWORK A\\n</host_instructions>"));
        assert!(text.contains("<role_instructions>\\nROLE A\\n</role_instructions>"));
        if sess == &override_sess {
            assert!(text.contains("<agent_instructions>\\nCUSTOM SESSION\\n</agent_instructions>"));
        } else {
            assert!(text.contains("<agent_instructions>\\nAGENT A\\n</agent_instructions>"));
        }
        req.finish(answer(&reply_text));
        settled(&host, &caller, sess, 1).await;
    }

    // Update Host prompt (`FRAMEWORK B`) via `host.reload` and update Agent (`ROLE B`, `AGENT B`).
    let mut cfg_b = cfg;
    cfg_b.prompts.host = "FRAMEWORK B".into();
    assert_eq!(
        host.reload_configuration(&caller, 0, prepared(&builder, cfg_b).await)
            .await
            .unwrap(),
        HostReloadResult::Applied {
            config_revision: 1,
            agents: Vec::new(),
        }
    );
    host.update_agent_async(
        &caller,
        &agent_ref,
        0,
        &AgentConfigPatch {
            role: Some(updated_role),
            instructions: Some("AGENT B".into()),
            ..AgentConfigPatch::default()
        },
    )
    .await
    .unwrap();

    // Brand-new Session immediately sees FRAMEWORK B / ROLE B / AGENT B.
    let fresh_create = host
        .create_session_async(
            &caller,
            SessionCreate {
                operation_id: OperationId::new().unwrap(),
                target: agent_ref.clone(),
                mode: None,
                overrides: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let fresh_sess = SessionRef {
        agent_id: agent_id.clone(),
        session_id: fresh_create.session_id.unwrap(),
    };
    send(
        &host,
        &caller,
        &fresh_sess,
        MessageMode::FollowUp,
        "fresh turn",
        None,
    );
    let fresh_req = fixture.next().await;
    let fresh_text = fresh_req.body.to_string();
    assert!(fresh_text.contains("<host_instructions>\\nFRAMEWORK B\\n</host_instructions>"));
    assert!(fresh_text.contains("<role_instructions>\\nROLE B\\n</role_instructions>"));
    assert!(fresh_text.contains("<agent_instructions>\\nAGENT B\\n</agent_instructions>"));
    fresh_req.finish(answer("fresh ok"));
    settled(&host, &caller, &fresh_sess, 1).await;

    // 1. Existing `manual_sess` stays pinned to FRAMEWORK A / ROLE A / AGENT A before compaction.
    send(
        &host,
        &caller,
        &manual_sess,
        MessageMode::FollowUp,
        &"still pinned ".repeat(80),
        None,
    );
    let pinned_req = fixture.next().await;
    let pinned_text = pinned_req.body.to_string();
    assert!(pinned_text.contains("<host_instructions>\\nFRAMEWORK A\\n</host_instructions>"));
    assert!(pinned_text.contains("<role_instructions>\\nROLE A\\n</role_instructions>"));
    assert!(pinned_text.contains("<agent_instructions>\\nAGENT A\\n</agent_instructions>"));
    pinned_req.finish(answer(&"pinned reply ".repeat(140)));
    settled(&host, &caller, &manual_sess, 2).await;

    // Manual `/compact` on `manual_sess` -> next Turn refreshes to FRAMEWORK B / ROLE B / AGENT B.
    host.session_compact(
        &caller,
        &manual_sess,
        CompactRequest {
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    fixture.next().await.finish(answer("Manual summary."));
    compacted(&host, &caller, &manual_sess).await;
    send(
        &host,
        &caller,
        &manual_sess,
        MessageMode::FollowUp,
        "after manual compact",
        None,
    );
    let refreshed_req = fixture.next().await;
    let refreshed_text = refreshed_req.body.to_string();
    assert!(refreshed_text.contains("<host_instructions>\\nFRAMEWORK B\\n</host_instructions>"));
    assert!(refreshed_text.contains("<role_instructions>\\nROLE B\\n</role_instructions>"));
    assert!(refreshed_text.contains("<agent_instructions>\\nAGENT B\\n</agent_instructions>"));
    refreshed_req.finish(answer("manual refreshed ok"));
    settled(&host, &caller, &manual_sess, 3).await;

    // 2. Existing `auto_sess` hits mid-turn automatic compaction -> the very next
    //    model request inside the SAME Turn immediately switches to FRAMEWORK B / ROLE B / AGENT B.
    send(
        &host,
        &caller,
        &auto_sess,
        MessageMode::FollowUp,
        &"auto follow-up context ".repeat(260),
        None,
    );
    let utility = fixture.next().await;
    assert!(
        utility.body.to_string().contains("Summarize")
            || utility.body["messages"][0]["role"] == "system"
    );
    utility.finish(answer("Auto summary."));
    let auto_refreshed_req = fixture.next().await;
    let auto_text = auto_refreshed_req.body.to_string();
    assert!(auto_text.contains("<compaction-summary>\\nAuto summary.\\n</compaction-summary>"));
    assert!(auto_text.contains("<host_instructions>\\nFRAMEWORK B\\n</host_instructions>"));
    assert!(auto_text.contains("<role_instructions>\\nROLE B\\n</role_instructions>"));
    assert!(auto_text.contains("<agent_instructions>\\nAGENT B\\n</agent_instructions>"));
    auto_refreshed_req.finish(answer("auto refreshed ok"));
    settled(&host, &caller, &auto_sess, 2).await;
    compacted(&host, &caller, &auto_sess).await;

    // 3. `override_sess` preserves its explicit `CUSTOM SESSION` instructions after
    //    manual `/compact` (Unchanged on short history) while still refreshing
    //    `FRAMEWORK B` and `ROLE B`.
    host.session_compact(
        &caller,
        &override_sess,
        CompactRequest {
            operation_id: OperationId::new().unwrap(),
        },
    )
    .unwrap();
    loop {
        let state = host.session_state(&caller, &override_sess).unwrap();
        if matches!(
            state.data.compaction.as_ref().map(|c| &c.state),
            Some(CompactionState::Finished {
                result: CompactionOutcome::Unchanged
            })
        ) {
            break;
        }
        tokio::task::yield_now().await;
    }
    send(
        &host,
        &caller,
        &override_sess,
        MessageMode::FollowUp,
        "after override compact",
        None,
    );
    let override_req = fixture.next().await;
    let override_text = override_req.body.to_string();
    assert!(override_text.contains("<host_instructions>\\nFRAMEWORK B\\n</host_instructions>"));
    assert!(override_text.contains("<role_instructions>\\nROLE B\\n</role_instructions>"));
    assert!(
        override_text.contains("<agent_instructions>\\nCUSTOM SESSION\\n</agent_instructions>")
    );
    assert!(!override_text.contains("AGENT B"));
    override_req.finish(answer("override ok"));
    settled(&host, &caller, &override_sess, 2).await;

    stop(&host).await;
}
