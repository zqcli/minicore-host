use super::*;
use crate::{protocol::AcpUsage, session_pool::build_launch_fingerprint};
use serde_json::json;

#[test]
fn prompt_stop_reason_and_usage_follow_dispatch_order() {
    for replies in [[1_u64, 2, 3], [3, 2, 1]] {
        let mut best_result = None;
        let mut usage_seq = 0;
        for seq in replies {
            select_prompt_result(
                &mut best_result,
                &mut usage_seq,
                seq,
                AcpPromptResult {
                    stop_reason: Some(format!("reason-{seq}")),
                    usage: (seq < 3).then(|| AcpUsage {
                        total_tokens: Some(seq * 100),
                        ..Default::default()
                    }),
                },
            );
        }
        let (seq, result) = best_result.unwrap();
        assert_eq!(seq, 3);
        assert_eq!(result.stop_reason.as_deref(), Some("reason-3"));
        assert_eq!(result.usage.unwrap().total_tokens, Some(200));
    }
}

#[test]
fn prompt_failure_takes_precedence_over_success_unless_cancelled() {
    let result = Some((1, AcpPromptResult::default()));
    let err = Fault::new(FaultKind::TurnModelRequestFailed, "steer prompt failed");
    let failure = finish_prompt_result(result.clone(), Some(err.clone()), false).unwrap_err();
    assert_eq!(failure, err);
    assert!(finish_prompt_result(result, Some(err), true).is_ok());
}

#[test]
fn launch_fingerprint_tracks_prompt_and_tool_spec_changes() {
    use minicore_host_runtime::tools::ToolSpec;
    use std::path::PathBuf;
    let cwd = PathBuf::from("/tmp/fp-ws");
    let mut launch = crate::AcpLaunchSpec {
        command: "fixture".into(),
        args: vec![],
        env: Default::default(),
        profile_name: "fixture".into(),
        allow_builtin_tools: false,
    };
    let read_spec = ToolSpec::new(
        "read".parse().unwrap(),
        "read file",
        json!({"type":"object"}),
    )
    .unwrap();
    let edit_spec = ToolSpec::new(
        "edit".parse().unwrap(),
        "edit file",
        json!({"type":"object"}),
    )
    .unwrap();

    let fp1 =
        build_launch_fingerprint(&launch, &cwd, "prompt-v1", std::slice::from_ref(&read_spec));
    let fp1_same =
        build_launch_fingerprint(&launch, &cwd, "prompt-v1", std::slice::from_ref(&read_spec));
    assert_eq!(fp1, fp1_same);

    let fp_prompt_changed =
        build_launch_fingerprint(&launch, &cwd, "prompt-v2", std::slice::from_ref(&read_spec));
    assert_ne!(fp1, fp_prompt_changed);

    let fp_tools_changed =
        build_launch_fingerprint(&launch, &cwd, "prompt-v1", &[read_spec, edit_spec]);
    assert_ne!(fp1, fp_tools_changed);

    launch
        .env
        .insert("ACP_TEST_SETTING".into(), "value-one".into());
    let fp_env_added = build_launch_fingerprint(&launch, &cwd, "prompt-v1", &[]);
    launch
        .env
        .insert("ACP_TEST_SETTING".into(), "value-two".into());
    let fp_env_changed = build_launch_fingerprint(&launch, &cwd, "prompt-v1", &[]);
    assert_ne!(fp_env_added, fp_env_changed);
    assert!(!fp_env_changed.contains("ACP_TEST_SETTING"));
    assert!(!fp_env_changed.contains("value-two"));
}
