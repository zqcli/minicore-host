use super::*;

fn response(stop_reason: &str) -> AcpPromptResult {
    AcpPromptResult {
        stop_reason: Some(stop_reason.to_owned()),
        usage: None,
    }
}

#[test]
fn completion_needs_an_explicit_compaction_report() {
    let mut report = CompactionReport::default();
    for update in [
        json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Compaction completed"}}),
        json!({"sessionUpdate":"usage_update","used":10,"size":1000}),
        json!({"sessionUpdate":"future_update","status":"completed"}),
    ] {
        report.observe(&update).unwrap();
    }
    assert!(report.finish(&response("end_turn")).is_err());
    assert_eq!(report.context, Some((10, Some(1000))));

    // Progress and summary are optional under ACP v1.
    report
        .observe(&json!({
            "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":"completed"
        }))
        .unwrap();
    assert!(matches!(report.finish(&response("end_turn")).unwrap(),
        AcpCompactOutcome::Compacted { compaction_id, summary: None } if compaction_id == "cmp_1"));
}

#[test]
fn compaction_summary_patches_and_chunks_share_the_reported_id() {
    let mut report = CompactionReport::default();
    report
        .observe(&json!({
            "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":"in_progress"
        }))
        .unwrap();
    report.observe(&json!({
        "sessionUpdate":"compaction_summary_chunk", "compactionId":"cmp_1", "content":{"type":"text","text":"partial"}
    })).unwrap();
    report.observe(&json!({
        "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":"completed", "summary":[{"type":"text","text":"authoritative"}]
    })).unwrap();
    report.observe(&json!({
        "sessionUpdate":"compaction_summary_chunk", "compactionId":"cmp_1", "content":{"type":"text","text":" summary"}
    })).unwrap();
    assert!(matches!(report.finish(&response("end_turn")).unwrap(),
        AcpCompactOutcome::Compacted { summary: Some(text), .. } if text == "authoritative summary"));

    report.observe(&json!({
        "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":"completed", "summary":null
    })).unwrap();
    assert!(matches!(
        report.finish(&response("end_turn")).unwrap(),
        AcpCompactOutcome::Compacted { summary: None, .. }
    ));
}

#[test]
fn a_completed_compaction_wins_over_late_cancellation() {
    let mut report = CompactionReport::default();
    report
        .observe(&json!({
            "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":"completed"
        }))
        .unwrap();
    assert!(matches!(
        report.finish(&response("cancelled")).unwrap(),
        AcpCompactOutcome::Compacted { .. }
    ));

    let report = CompactionReport::default();
    assert!(matches!(
        report.finish(&response("cancelled")).unwrap(),
        AcpCompactOutcome::Cancelled
    ));
}

#[test]
fn failed_cancelled_and_unknown_states_are_not_success() {
    for (status, cancelled) in [
        ("failed", false),
        ("cancelled", true),
        ("future_status", false),
        ("in_progress", false),
    ] {
        let mut report = CompactionReport::default();
        report.observe(&json!({
            "sessionUpdate":"compaction_update", "compactionId":"cmp_1", "status":status, "error":"reported failure"
        })).unwrap();
        let outcome = report.finish(&response("end_turn"));
        if cancelled {
            assert!(matches!(outcome.unwrap(), AcpCompactOutcome::Cancelled));
        } else {
            assert!(outcome.is_err());
        }
    }
}

#[test]
fn stale_completion_does_not_confirm_an_unfinished_later_compaction() {
    let mut report = CompactionReport::default();
    for (id, status) in [("cmp_1", "completed"), ("cmp_2", "in_progress")] {
        report
            .observe(&json!({
                "sessionUpdate":"compaction_update", "compactionId":id, "status":status
            }))
            .unwrap();
    }
    assert!(report.finish(&response("end_turn")).is_err());
}

#[test]
fn malformed_reports_and_tool_execution_are_rejected() {
    for update in [
        json!({"sessionUpdate":"compaction_update","status":"completed"}),
        json!({"sessionUpdate":"compaction_update","compactionId":"","status":"completed"}),
        json!({"sessionUpdate":"compaction_update","compactionId":"cmp_1"}),
        json!({"sessionUpdate":"tool_call","toolCallId":"call_1"}),
    ] {
        assert!(CompactionReport::default().observe(&update).is_err());
    }
}
