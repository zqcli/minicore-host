use super::*;

#[test]
fn explicit_execution_wins_and_legacy_proof_stops_at_physical_eof() {
    let legacy = LegacyExecutionBaseline {
        agent_id: AgentId::new().unwrap(),
        source: AgentSource::External("agy".parse().unwrap()),
        end_position_exclusive: 5,
    };
    let mut row = HistoryRecord::new(SessionId::new().unwrap(), 4, HistoryEntry::UtilityUsage);
    assert_eq!(resolve_record_execution(&row, None), None);
    let resolved = resolve_record_execution(&row, Some(&legacy)).unwrap();
    assert_eq!(resolved.agent_id, legacy.agent_id);
    assert_eq!(resolved.usage_scope, UsageScope::TurnAggregate);
    let explicit = origin_for(&AgentId::new().unwrap(), &AgentSource::Native);
    row.execution = Some(explicit.clone());
    assert_eq!(
        resolve_record_execution(&row, Some(&legacy)),
        Some(explicit)
    );
    row.execution = None;
    row.position = 5;
    assert_eq!(resolve_record_execution(&row, Some(&legacy)), None);
}
