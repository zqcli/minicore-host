use super::*;
use crate::HistoryRecordData;

#[test]
fn history_projection_preserves_explicit_and_missing_execution() {
    let mut row = HistoryRecord::new(
        SessionId::new().unwrap(),
        4,
        HistoryEntry::TurnFinished {
            remote_delivery: None,
            turn_id: TurnId::new().unwrap(),
            finished_at: Timestamp::now(),
            requests: 0,
            tool_rounds: 0,
            model_attempts: Vec::new(),
            outcome: TurnOutcome::Completed,
            reason: None,
        },
    );
    assert_eq!(
        HistoryRecordData::from_record(&row).unwrap().execution,
        None
    );
    row.execution = Some(origin_for(
        &AgentId::new().unwrap(),
        &AgentSource::External("agy".parse().unwrap()),
    ));
    let execution = HistoryRecordData::from_record(&row).unwrap().execution;
    assert_eq!(execution, row.execution);
    assert_eq!(execution.unwrap().usage_scope, UsageScope::TurnAggregate);
}
