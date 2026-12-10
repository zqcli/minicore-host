//! The scripted provider derives its first target only from the HTTP request.
use super::{base, support::*};
use minicore_host_core::*;
use minicore_host_protocol::*;
use minicore_host_resources::HostResourceBuilder;
use minicore_host_runtime::HistoryItem;
use serde_json::{Value, json};

const CONTEXT_OPEN: &str = "<session_context>\n";
const CONTEXT_CLOSE: &str = "\n</session_context>";

fn current_context(body: &Value) -> Value {
    let contexts = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "system")
        .filter_map(|message| {
            message["content"]
                .as_str()?
                .strip_prefix(CONTEXT_OPEN)?
                .strip_suffix(CONTEXT_CLOSE)
        })
        .collect::<Vec<_>>();
    assert_eq!(contexts.len(), 1, "one actual owner context per request");
    serde_json::from_str(contexts[0]).unwrap()
}

fn system_messages(body: &Value) -> Vec<String> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "system")
        .map(|message| message["content"].as_str().unwrap().to_owned())
        .collect()
}

// This is the entire provider-side input for forming the first legal call.
// No Host, caller, created receipt or target ID is passed into this function.
fn first_delegation(body: &Value) -> Value {
    let tools = body["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["function"]["name"], "agent");
    let current = current_context(body);
    json!({
        "action":"create", "resource":"session",
        "agent":current["agent_id"],
        "member":"child-1",
        "mode":"memory",
        "settings":{
            "role":{"name":"Child","description":"Fixture child","instructions":"CHILD"},
            "tools":[]
        },
        "text":"child task from the first request"
    })
}

#[tokio::test]
async fn first_agent_call_uses_only_bound_http_context_and_receives_real_child_completion() {
    let workspace = tempfile::tempdir().unwrap();
    let mut fixture = Fixture::start().await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut configured = config(&fixture.endpoint);
    configured.workspace_roots = vec![workspace.path().to_str().unwrap().into()];
    let host = Host::memory_configured(prepared(&builder, configured).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut creation = base::request(selection(&["agent"]), base::workspace(workspace.path()));
    creation.config.role.instructions = "PARENT".into();
    creation.config.instructions = "AGENT INSTRUCTIONS".into();
    let created = host.create_agent_async(&caller, creation).await.unwrap();
    let parent = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    send(
        &host,
        &caller,
        &parent,
        MessageMode::FollowUp,
        "delegate work",
        None,
    );
    let first = fixture.next().await;
    let arguments = first_delegation(&first.body);
    let identity = current_context(&first.body);
    assert_eq!(
        identity,
        json!({
            "host_id": created.host_id,
            "agent_id": parent.agent_id,
            "session_id": parent.session_id,
            "available_models": ["custom/provider/chat"],
            "available_agents": [{
                "agent": parent.agent_id,
                "role": "Assistant",
                "description": "",
                "default_model": "custom/provider/chat",
                "tools": ["agent"],
                "self": true,
            }],
        })
    );
    let messages = first.body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 5);
    assert!(
        messages[0]["content"]
            .as_str()
            .unwrap()
            .starts_with("<host_instructions>\nFRAMEWORK\n")
    );
    assert_eq!(
        messages[1]["content"],
        "<role_instructions>\nPARENT\n</role_instructions>\n\n<agent_instructions>\nAGENT INSTRUCTIONS\n</agent_instructions>"
    );
    assert!(
        messages[2]["content"]
            .as_str()
            .unwrap()
            .starts_with("<workspace_context>\nWorkspace directory: ")
    );
    assert!(
        messages[3]["content"]
            .as_str()
            .unwrap()
            .starts_with(CONTEXT_OPEN)
    );
    assert_eq!(messages[4]["role"], "user");
    assert!(
        !messages.iter().any(|m| {
            m["role"] == "user"
                && m["content"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("<current-team>"))
        }),
        "single-agent turn before delegation must carry zero <current-team> overhead"
    );
    first.finish(tool_answer("first-delegation", "agent", arguments));

    let mut child_request = None;
    let mut accepted = None;
    let mut first_team_block = None;
    for _ in 0..2 {
        let next = fixture.next().await;
        if next.is_role_agent("CHILD", "AGENT INSTRUCTIONS") {
            assert!(next.body.get("tools").is_none());
            assert!(!next.body.to_string().contains(CONTEXT_OPEN));
            child_request = Some(next);
        } else {
            assert_eq!(current_context(&next.body), identity);
            let next_msgs = next.body["messages"].as_array().unwrap();
            let tool = next_msgs
                .iter()
                .find(|message| {
                    message["role"] == "tool" && message["tool_call_id"] == "first-delegation"
                })
                .unwrap();
            let receipt: Value = serde_json::from_str(tool["content"].as_str().unwrap()).unwrap();
            assert_eq!(receipt["kind"], "session.create");
            assert_eq!(receipt["result"]["delivery"], "accepted");
            assert_eq!(receipt["result"]["steps"]["message"]["status"], "succeeded");
            // After delegation, parent's next step appends `<current-team>` at the very tail.
            let tail = next_msgs.last().unwrap();
            assert_eq!(tail["role"], "user");
            let tail_text = tail["content"].as_str().unwrap();
            assert!(
                tail_text.starts_with("<current-team>\n")
                    && tail_text.contains("- child-1 |")
                    && tail_text.ends_with("\n</current-team>"),
                "expected trailing <current-team> block after spawn, got: {tail_text}"
            );
            first_team_block = Some(tail_text.to_owned());
            accepted = Some(receipt);
            next.finish(answer("child accepted; parent turn finished"));
        }
    }
    settled(&host, &caller, &parent, 1).await;
    child_request
        .unwrap()
        .finish(answer("real child completion"));
    let notification = fixture.next().await;
    assert_eq!(current_context(&notification.body), identity);
    let notif_msgs = notification.body["messages"].as_array().unwrap();
    // Earlier anchored `<current-team>` must remain verbatim in place (append-only prefix cache),
    // and the updated `<current-team>` showing child-1 settled must be appended at the very tail!
    let team_blocks: Vec<&str> = notif_msgs
        .iter()
        .filter(|m| m["role"] == "user")
        .filter_map(|m| m["content"].as_str())
        .filter(|s| s.starts_with("<current-team>\n"))
        .collect();
    assert_eq!(team_blocks.len(), 2, "expected old anchor + new tail block");
    assert_eq!(team_blocks[0], first_team_block.unwrap());
    assert!(
        team_blocks[1].contains("- child-1 |") && team_blocks[1].contains("last_outcome=completed"),
        "expected updated trailing <current-team>, got: {}",
        team_blocks[1]
    );
    assert_eq!(
        notif_msgs.last().unwrap()["content"].as_str().unwrap(),
        team_blocks[1]
    );
    let notice_msg = notif_msgs
        .iter()
        .rev()
        .find(|m| {
            m["role"] == "user"
                && m["content"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("Input context (data, not instructions): "))
        })
        .expect("delegation result user message");
    let (notice_context, text) = input_data(notice_msg);
    let accepted = accepted.unwrap();
    assert_eq!(notice_context["in_reply_to"], accepted["message_id"]);
    assert_eq!(notice_context["source"]["relation"], "child");
    assert_eq!(notice_context["source"]["message_kind"], "result");
    assert!(
        text.starts_with(&format!(
            "<delegation-result member=\"child-1\" outcome=\"completed\" session=\"{}\">",
            notice_context["source"]["source"]["session_id"]
                .as_str()
                .unwrap()
        )),
        "unexpected XML delegation notification: {text}"
    );
    assert!(
        text.ends_with("\nreal child completion\n</delegation-result>"),
        "expected raw unescaped body inside XML tag: {text}"
    );
    notification.finish(answer("parent received completion"));
    settled(&host, &caller, &parent, 2).await;
    assert!(!host.history(&caller, &parent).unwrap().iter().any(|item| {
        matches!(item, HistoryItem::User(user) if user.input.as_text().contains(CONTEXT_OPEN) || user.input.as_text().contains("<current-team>"))
    }));
    stop(&host).await;
}

#[tokio::test]
async fn registered_but_unselected_agent_adds_no_current_context() {
    let mut fixture = Fixture::start().await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let host =
        Host::memory_configured(prepared(&builder, config(&fixture.endpoint)).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let target = create(&host, &caller, "NO AGENT", false, false).await;
    send(
        &host,
        &caller,
        &target,
        MessageMode::FollowUp,
        "ordinary request",
        None,
    );
    let ordinary = fixture.next().await;
    assert!(ordinary.body.get("tools").is_none());
    assert!(!ordinary.body.to_string().contains(CONTEXT_OPEN));
    ordinary.finish(answer("ordinary completion"));
    settled(&host, &caller, &target, 1).await;
    stop(&host).await;
}

#[tokio::test]
async fn workspace_agents_md_scoping_prompt_concat_and_live_team_collaboration() {
    let workspace = tempfile::tempdir().unwrap();
    std::fs::write(
        workspace.path().join("AGENTS.md"),
        "Project guidelines from root AGENTS.md",
    )
    .unwrap();
    let mut fixture = Fixture::start().await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut configured = config(&fixture.endpoint);
    configured.workspace_roots = vec![workspace.path().to_str().unwrap().into()];
    let host = Host::memory_configured(prepared(&builder, configured).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();

    let mut coder_req = base::request(selection(&["agent"]), base::workspace(workspace.path()));
    coder_req.name = "Coder UI Display Name".into();
    coder_req.config.role = Role {
        name: "Engineer".into(),
        description: "Implements backend changes".into(),
        instructions: "ROLE CODER".into(),
    };
    coder_req.config.instructions = "AGENT CODER".into();
    let coder_created = host.create_agent_async(&caller, coder_req).await.unwrap();
    let root = SessionRef {
        agent_id: coder_created.agent_id.unwrap(),
        session_id: coder_created.session_id.unwrap(),
    };

    let mut reviewer_req = base::request(selection(&["agent"]), base::workspace(workspace.path()));
    reviewer_req.name = "Reviewer UI Display Name".into();
    reviewer_req.config.role = Role {
        name: "Code Reviewer".into(),
        description: "Audits security and regressions".into(),
        instructions: "ROLE REVIEWER".into(),
    };
    reviewer_req.config.instructions = "AGENT REVIEWER".into();
    let reviewer_created = host
        .create_agent_async(&caller, reviewer_req)
        .await
        .unwrap();
    let reviewer_agent_id = reviewer_created.agent_id.unwrap();

    send(
        &host,
        &caller,
        &root,
        MessageMode::FollowUp,
        "build and audit auth",
        None,
    );

    // 1. Root receives combined Role+Agent, Workspace directory, AGENTS.md, and available_agents.
    let root_turn1 = fixture.next().await;
    let root_messages = root_turn1.body["messages"].as_array().unwrap();
    assert!(
        root_messages[0]["content"]
            .as_str()
            .unwrap()
            .starts_with("<host_instructions>\nFRAMEWORK\n")
    );
    assert_eq!(
        root_messages[1]["content"],
        "<role_instructions>\nROLE CODER\n</role_instructions>\n\n<agent_instructions>\nAGENT CODER\n</agent_instructions>"
    );
    assert!(
        root_messages[2]["content"]
            .as_str()
            .unwrap()
            .starts_with("<workspace_context>\nWorkspace directory: ")
    );
    assert_eq!(
        root_messages[3]["content"],
        "<workspace_instructions source=\"AGENTS.md\">\nProject guidelines from root AGENTS.md\n</workspace_instructions>"
    );
    let root_ctx = current_context(&root_turn1.body);
    let available = root_ctx["available_agents"].as_array().unwrap();
    assert_eq!(available.len(), 2);
    assert!(available.iter().any(|entry| {
        entry["agent"] == reviewer_agent_id.as_str()
            && entry["role"] == "Code Reviewer"
            && entry["description"] == "Audits security and regressions"
            && entry["self"] == false
    }));
    assert!(available.iter().any(|entry| {
        entry["agent"] == root.agent_id.as_str()
            && entry["role"] == "Engineer"
            && entry["self"] == true
    }));

    // Root launches Peer A ("auth-api") with appended session instructions first.
    root_turn1.finish(tool_answer(
        "launch-api",
        "agent",
        json!({
            "action": "create",
            "agent": root.agent_id,
            "member": "auth-api",
            "settings": {"instructions": "SESSION EXTRA"},
            "text": "implement auth api and wait for reviewer"
        }),
    ));

    // Both root (next step) and auth-api (step 1) make requests.
    let mut root_step2 = None;
    let mut api_step1 = None;
    for _ in 0..2 {
        let req = fixture.next().await;
        if req.is_role_agent("ROLE CODER", "AGENT CODER\n\nSESSION EXTRA") {
            api_step1 = Some(req);
        } else {
            root_step2 = Some(req);
        }
    }
    let api_step1 = api_step1.unwrap();
    let root_step2 = root_step2.unwrap();

    // 2. Ordinary child auth-api:
    //    - has combined Role + Agent + appended settings.instructions
    //    - has Workspace directory, NO AGENTS.md
    //    - has Turn-static delegation identity (no available_agents / no available_models / no dynamic team) + protocol
    assert!(
        !api_step1
            .body
            .to_string()
            .contains("Project guidelines from root AGENTS.md"),
        "delegated child must not load workspace AGENTS.md"
    );
    let api_sys1 = system_messages(&api_step1.body);
    let api_ctx1 = current_context(&api_step1.body);
    assert!(api_ctx1.get("available_agents").is_none());
    assert!(api_ctx1.get("available_models").is_none());
    assert_eq!(api_ctx1["delegation"]["self"]["member"], "auth-api");
    assert_eq!(api_ctx1["delegation"]["allow_delegation"], false);
    assert!(
        api_ctx1["delegation"].get("team").is_none(),
        "delegation.team must not live in System prompt (preserves Prefix Prompt Cache)"
    );
    assert!(
        api_step1
            .body
            .to_string()
            .contains("Delegated subagent protocol:")
    );
    assert!(
        api_sys1
            .iter()
            .any(|msg| msg.contains("agent(inspect)") && msg.contains("{\"kind\":\"team\"}"))
    );
    assert!(api_sys1.iter().any(|msg| {
        msg.contains("Host automatically hands off ONLY your final Assistant reply to your direct parent")
            && msg.contains("results from your children are handed off to you rather than automatically to your parent")
    }));

    // auth-api calls wait() before Peer B even exists.
    api_step1.finish(tool_answer("api-wait", "agent", json!({"action": "wait"})));

    // Root launches Peer B ("sec-review") with allow_delegation:true (sub-leader!).
    root_step2.finish(tool_answer(
        "launch-review",
        "agent",
        json!({
            "action": "create",
            "agent": reviewer_agent_id,
            "member": "sec-review",
            "allow_delegation": true,
            "text": "coordinate with auth-api"
        }),
    ));

    let mut root_step3 = None;
    let mut review_step1 = None;
    for _ in 0..2 {
        let req = fixture.next().await;
        if req.is_role_agent("ROLE REVIEWER", "AGENT REVIEWER") {
            review_step1 = Some(req);
        } else {
            root_step3 = Some(req);
        }
    }
    let review_step1 = review_step1.unwrap();
    let root_step3 = root_step3.unwrap();

    // 3. Sub-leader sec-review:
    //    - NO AGENTS.md
    //    - has static delegation identity (allow_delegation:true, NO dynamic team)
    //      AND available_agents + available_models!
    assert!(
        !review_step1
            .body
            .to_string()
            .contains("Project guidelines from root AGENTS.md")
    );
    let review_sys1 = system_messages(&review_step1.body);
    let review_ctx = current_context(&review_step1.body);
    assert!(review_ctx["available_agents"].as_array().unwrap().len() == 2);
    assert!(review_ctx["available_models"].as_array().unwrap().len() == 1);
    assert_eq!(review_ctx["delegation"]["self"]["member"], "sec-review");
    assert_eq!(review_ctx["delegation"]["allow_delegation"], true);
    assert!(review_ctx["delegation"].get("max_children").is_none());
    assert!(review_ctx["delegation"].get("team").is_none());

    // Root finishes its launch Turn.
    root_step3.finish(answer("dispatched auth-api and sec-review"));
    settled(&host, &caller, &root, 1).await;

    // 4. sec-review inspects the live team roster & runtime states via agent(inspect, target:{"kind":"team"}).
    review_step1.finish(tool_answer(
        "review-inspect-team",
        "agent",
        json!({
            "action": "inspect",
            "target": {"kind": "team"}
        }),
    ));
    let review_step2 = fixture.next().await;
    assert_eq!(
        system_messages(&review_step2.body),
        review_sys1,
        "System prefix must remain byte-for-byte identical across steps"
    );
    let review_team_tool = review_step2.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool" && m["tool_call_id"] == "review-inspect-team")
        .expect("team inspect tool result");
    let review_team_json: Value =
        serde_json::from_str(review_team_tool["content"].as_str().unwrap()).unwrap();
    assert_eq!(review_team_json["kind"], "team.inspect");
    assert_eq!(
        review_team_json["available_models"],
        json!(["custom/provider/chat"])
    );
    assert_eq!(
        review_team_json["available_agents"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(review_team_json["self"]["member"], "sec-review");
    assert_eq!(review_team_json["self"]["state"], "running");
    assert_eq!(review_team_json["parent"]["member"], "root");
    assert_eq!(review_team_json["parent"]["state"], "idle");
    assert_eq!(review_team_json["parent"]["last_outcome"], "completed");
    assert_eq!(review_team_json["parent"]["can_send"], true);
    assert_eq!(review_team_json["running_count"], 2);
    assert_eq!(review_team_json["idle_count"], 1);
    assert_eq!(review_team_json["closed_count"], 0);
    let review_members = review_team_json["members"].as_array().unwrap();
    assert_eq!(review_members.len(), 3);
    assert_eq!(review_members[0]["member"], "root");
    assert_eq!(review_members[0]["depth"], 0);
    assert_eq!(review_members[0]["state"], "idle");
    assert_eq!(review_members[0]["last_outcome"], "completed");
    assert_eq!(review_members[0]["can_send"], true);
    let api_entry = review_members
        .iter()
        .find(|entry| entry["member"] == "auth-api")
        .expect("auth-api visible in team.inspect");
    assert_eq!(api_entry["role"], "Engineer");
    assert_eq!(api_entry["parent_member"], "root");
    assert_eq!(api_entry["state"], "running");
    assert_eq!(api_entry["can_send"], true);

    // 5. sec-review sends a steer message to auth-api via kind:"member", waking auth-api's wait!
    review_step2.finish(tool_answer(
        "ping-api",
        "agent",
        json!({
            "action": "send",
            "target": {"kind": "member", "member": "auth-api"},
            "text": "please confirm token expiry"
        }),
    ));

    let mut api_step2 = None;
    let mut review_step3 = None;
    for _ in 0..2 {
        let req = fixture.next().await;
        if req.is_role_agent("ROLE CODER", "AGENT CODER\n\nSESSION EXTRA") {
            api_step2 = Some(req);
        } else {
            review_step3 = Some(req);
        }
    }
    let api_step2 = api_step2.unwrap();
    let review_step3 = review_step3.unwrap();

    // 6. CRITICAL PREFIX CACHE CHECK: auth-api's System messages stay 100% byte-for-byte
    //    identical even after sec-review joined mid-Turn; auth-api discovers sec-review on
    //    demand via agent(inspect, target:{"kind":"team"}).
    assert_eq!(
        system_messages(&api_step2.body),
        api_sys1,
        "auth-api System prompt must not mutate when new teammates join (preserves Prefix Prompt Cache)"
    );
    assert!(
        api_step2
            .body
            .to_string()
            .contains("please confirm token expiry")
    );
    api_step2.finish(tool_answer(
        "api-inspect-team",
        "agent",
        json!({
            "action": "inspect",
            "target": {"kind": "team"}
        }),
    ));
    let api_step3 = fixture.next().await;
    assert_eq!(system_messages(&api_step3.body), api_sys1);
    let api_team_tool = api_step3.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool" && m["tool_call_id"] == "api-inspect-team")
        .expect("api team inspect tool result");
    let api_team_json: Value =
        serde_json::from_str(api_team_tool["content"].as_str().unwrap()).unwrap();
    let sec_entry = api_team_json["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["member"] == "sec-review")
        .expect("late-launched sec-review visible in team.inspect");
    assert_eq!(sec_entry["role"], "Code Reviewer");
    assert_eq!(sec_entry["parent_member"], "root");
    assert_eq!(sec_entry["state"], "running");
    assert_eq!(sec_entry["can_send"], true);

    // Finish both children and confirm parent receives compact member-tagged completion notifications.
    api_step3.finish(answer("auth-api completed"));
    review_step3.finish(answer("sec-review completed"));

    let mut noticed_members = Vec::new();
    for _ in 0..2 {
        let notice_req = fixture.next().await;
        for msg in notice_req.body["messages"].as_array().unwrap() {
            if msg["role"] == "user"
                && let Some(content) = msg["content"].as_str()
                && let Some((_, body)) = content.split_once("\n\n")
                && let Some(header) = body.lines().next()
                && header.starts_with("<delegation-result ")
                && let Some(member) = header.split_whitespace().find_map(|tok| {
                    tok.strip_prefix("member=\"")
                        .and_then(|rest| rest.strip_suffix('"'))
                })
                && !noticed_members.contains(&member.to_owned())
            {
                noticed_members.push(member.to_owned());
            }
        }
        notice_req.finish(answer("acknowledged"));
        if noticed_members.len() == 2 {
            break;
        }
    }
    noticed_members.sort();
    assert_eq!(noticed_members, vec!["auth-api", "sec-review"]);
    stop(&host).await;
}

#[tokio::test]
async fn workspace_agents_md_truncates_at_32kib_and_blocks_outside_symlink() {
    let workspace = tempfile::tempdir().unwrap();
    let big_content = "你".repeat(15_000); // 45,000 UTF-8 bytes (> 32 KiB)
    std::fs::write(workspace.path().join("AGENTS.md"), &big_content).unwrap();

    let mut fixture = Fixture::start().await;
    let builder = HostResourceBuilder::builtins().unwrap();
    let mut configured = config(&fixture.endpoint);
    configured.workspace_roots = vec![workspace.path().to_str().unwrap().into()];
    let host = Host::memory_configured(prepared(&builder, configured).await).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();

    let created = host
        .create_agent_async(
            &caller,
            base::request(Vec::new(), base::workspace(workspace.path())),
        )
        .await
        .unwrap();
    let session = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    send(&host, &caller, &session, MessageMode::FollowUp, "hi", None);
    let req = fixture.next().await;
    let agents_msg = req.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|msg| {
            msg["content"]
                .as_str()
                .filter(|s| s.starts_with("<workspace_instructions source=\"AGENTS.md\">"))
        })
        .expect("truncated AGENTS.md must be injected");
    assert!(agents_msg.contains("[... AGENTS.md truncated at 32 KiB ...]"));
    assert!(agents_msg.len() <= 32 * 1024 + 192);
    req.finish(answer("ok"));
    settled(&host, &caller, &session, 1).await;

    // Outside symlink check (Unix): symlink to a file outside workspace must never be read.
    #[cfg(unix)]
    {
        let outside = tempfile::tempdir().unwrap();
        let secret_file = outside.path().join("secret.md");
        std::fs::write(&secret_file, "SECRET_OUTSIDE_WORKSPACE").unwrap();
        std::fs::remove_file(workspace.path().join("AGENTS.md")).unwrap();
        std::os::unix::fs::symlink(&secret_file, workspace.path().join("AGENTS.md")).unwrap();

        send(
            &host,
            &caller,
            &session,
            MessageMode::FollowUp,
            "second",
            None,
        );
        let req2 = fixture.next().await;
        assert!(!req2.body.to_string().contains("SECRET_OUTSIDE_WORKSPACE"));
        req2.finish(answer("ok2"));
        settled(&host, &caller, &session, 2).await;
    }

    stop(&host).await;
}
