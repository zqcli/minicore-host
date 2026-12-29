use super::*;
use minicore_host_runtime::history::{SummaryHistory, UserHistory, UserMessageKind};
use minicore_host_runtime::prompt::HistoryHead;
use minicore_host_runtime::{HistoryItem, LoopId, Text, UserInput};

fn user_item(text: &str) -> HistoryItem {
    HistoryItem::User(UserHistory {
        loop_id: LoopId::new().unwrap(),
        kind: UserMessageKind::Prompt,
        input: UserInput::text(text).unwrap(),
    })
}

fn summary_item(text: &str) -> HistoryItem {
    HistoryItem::Summary(SummaryHistory {
        content: Text::new(text),
    })
}

fn user_msg(text: &str) -> ModelMessage {
    ModelMessage::user(text).unwrap()
}

#[test]
fn team_tail_registry_anchors_append_only_and_resets_on_compaction() {
    let registry = TeamTailRegistry::default();
    let session_id = "0123456789abcdefghjk".parse::<SessionId>().unwrap();

    // Step 0: no subagents -> zero overhead, no extra message.
    let u0 = user_item("start");
    let h0 = [u0.clone()];
    let (out0, idx0) = registry.project_with_anchors(
        &session_id,
        h0.first().map(HistoryHead::from),
        vec![user_msg("start")],
        None,
    );
    assert_eq!(out0, vec![user_msg("start")]);
    assert_eq!(idx0, None);

    // Step 1: subagent spawned -> appended at tail (index 1).
    let snap1 = "<delegations>\nworker: running\n</delegations>";
    let (out1, idx1) = registry.project_with_anchors(
        &session_id,
        h0.first().map(HistoryHead::from),
        vec![user_msg("start")],
        Some(snap1.to_owned()),
    );
    assert_eq!(out1, vec![user_msg("start"), user_msg(snap1)]);
    assert_eq!(idx1, Some(vec![0]));

    // Step 2: history grows, snapshot unchanged -> snap1 stays anchored at index 1, nothing new appended.
    let h2 = [u0, user_item("follow")];
    let (out2, idx2) = registry.project_with_anchors(
        &session_id,
        h2.first().map(HistoryHead::from),
        vec![user_msg("start"), user_msg("follow")],
        Some(snap1.to_owned()),
    );
    assert_eq!(
        out2,
        vec![user_msg("start"), user_msg(snap1), user_msg("follow")]
    );
    assert_eq!(idx2, Some(vec![0, 2]));

    // Step 3: snapshot changes -> snap1 stays verbatim at index 1, snap2 appended at tail!
    let snap2 = "<delegations>\nworker: completed\n</delegations>";
    let (out3, idx3) = registry.project_with_anchors(
        &session_id,
        h2.first().map(HistoryHead::from),
        vec![user_msg("start"), user_msg("follow")],
        Some(snap2.to_owned()),
    );
    assert_eq!(
        out3,
        vec![
            user_msg("start"),
            user_msg(snap1),
            user_msg("follow"),
            user_msg(snap2),
        ]
    );
    assert_eq!(idx3, Some(vec![0, 2]));

    // Step 4: compaction replaces head with Summary -> old anchors cleared, latest snap2 appended cleanly at tail.
    let compacted = [summary_item("sum-1"), user_item("resume")];
    let (out4, idx4) = registry.project_with_anchors(
        &session_id,
        compacted.first().map(HistoryHead::from),
        vec![
            ModelMessage::system("<compaction-summary>\nsum-1\n</compaction-summary>").unwrap(),
            user_msg("resume"),
        ],
        Some(snap2.to_owned()),
    );
    assert_eq!(
        out4,
        vec![
            ModelMessage::system("<compaction-summary>\nsum-1\n</compaction-summary>").unwrap(),
            user_msg("resume"),
            user_msg(snap2),
        ]
    );
    assert_eq!(idx4, Some(vec![0, 1]));
}

#[test]
fn team_tail_replaces_the_same_position_and_resets_after_history_shrinks() {
    let registry = TeamTailRegistry::default();
    let session = SessionId::new().unwrap();
    let head = HistoryHead::from(&user_item("first"));
    let project = |len, block: &str| {
        registry.project_with_anchors(
            &session,
            Some(head.clone()),
            vec![user_msg("item"); len],
            Some(block.to_owned()),
        )
    };
    project(2, "old");
    let (replaced, indices) = project(2, "latest");
    assert_eq!(indices, Some(vec![0, 1]));
    assert_eq!(
        replaced,
        [user_msg("item"), user_msg("item"), user_msg("latest")]
    );
    let (shorter, indices) = project(1, "latest");
    assert_eq!(indices, Some(vec![0]));
    assert_eq!(shorter, [user_msg("item"), user_msg("latest")]);
}

#[test]
fn collaboration_protocol_omits_blank_text_and_normalizes_line_endings() {
    assert_eq!(render_subagent_protocol(" \r\n\t"), None);
    assert_eq!(
        render_subagent_protocol("  a\r\nb\rc\n").as_deref(),
        Some("<subagent_protocol>\na\nb\nc\n</subagent_protocol>")
    );
}

#[test]
fn external_agent_prompt_wraps_layers_in_snake_case_tags() {
    let prompt = build_external_agent_prompt(
        "HOST RULE",
        "ROLE RULE",
        "AGENT RULE",
        Some("<session_context>\n{\"host_id\":\"h1\"}\n</session_context>"),
    );
    assert!(prompt.contains("<host_instructions>\nHOST RULE\n</host_instructions>"));
    assert!(prompt.contains("<role_instructions>\nROLE RULE\n</role_instructions>"));
    assert!(prompt.contains("<agent_instructions>\nAGENT RULE\n</agent_instructions>"));
    assert!(prompt.contains("<session_context>\n{\"host_id\":\"h1\"}\n</session_context>"));
}
