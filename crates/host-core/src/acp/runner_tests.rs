use super::*;
use crate::acp::{
    protocol::{AcpRequestError, AcpRpcError, AcpUsage},
    session_pool::{build_launch_fingerprint, is_missing_external_session_error},
};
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
fn resume_falls_back_only_for_missing_or_invalid_sessions() {
    use FaultKind::*;

    for (code, kind, message, missing) in [
        (
            -32000_i64,
            TurnModelRequestFailed,
            "Session abc NOT FOUND",
            true,
        ),
        (-32000, TurnModelRequestFailed, "Session expired", true),
        (-32000, TurnModelRequestFailed, "Unknown session abc", true),
        (-32000, TurnModelRequestFailed, "Invalid sessionId", true),
        (-32602, SessionConfigInvalid, "invalid sessionId", true),
        (-32602, SessionConfigInvalid, "Invalid params", false),
        (-32602, SessionConfigInvalid, "invalid cwd", false),
        (-32002, TurnModelRequestFailed, "Resource not found", true),
        (
            -32000,
            TurnModelUpstreamAuthenticationFailed,
            "Session expired, authenticate again",
            false,
        ),
        (
            -32000,
            TurnModelUpstreamRateLimited,
            "Session expired",
            false,
        ),
        (-32601, TurnModelRequestFailed, "Method not found", false),
        (
            -32601,
            TurnModelRequestFailed,
            "Unknown session command",
            false,
        ),
        (-32603, TurnModelRequestFailed, "Storage not found", false),
        (
            -32000,
            TurnModelRequestFailed,
            "OAuth token expired while resuming session",
            false,
        ),
    ] {
        let err = AcpRequestError::Rpc(Box::new(AcpRpcError {
            method: "session/resume",
            code,
            message: message.to_owned(),
            fault: Fault::new(kind, message),
        }));
        assert_eq!(
            is_missing_external_session_error(&err),
            missing,
            "code={code} message={message}"
        );
    }

    assert!(!is_missing_external_session_error(&AcpRequestError::Fault(
        Fault::new(
            TurnModelRequestFailed,
            "ACP request `session/resume` timed out after 60s",
        )
    )));
    assert!(!is_missing_external_session_error(&AcpRequestError::Fault(
        Fault::new(
            TurnModelRequestFailed,
            "ACP connection closed during `session/resume`: unknown session",
        )
    )));
}

#[test]
fn launch_fingerprint_tracks_prompt_and_tool_spec_changes() {
    let home = PathBuf::from("/tmp/fp-home");
    let cwd = PathBuf::from("/tmp/fp-ws");
    let launch = crate::acp::profile::resolve_agy_launch_with_home(None, &home).unwrap();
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
}
