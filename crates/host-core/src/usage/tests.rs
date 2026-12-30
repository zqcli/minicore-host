//! Comprehensive unit tests for single-ledger event-push `UsageTracker`.

use std::collections::BTreeMap;
use std::fs;

use minicore_host_protocol::{
    AgentId, MessageId, MessageMode, MessageSource, SessionId, SessionRef, Timestamp, TurnId,
    TurnOutcome,
};
use minicore_host_runtime::model::{
    ModelCredentialSource, ModelFinishReason, ModelPartial, ModelRef, ModelTiming,
    ModelUsageSource, ReasoningPreference, Usage,
};
use minicore_host_runtime::tools::{ToolName, ToolOutput, ToolResultOutcome};
use minicore_host_runtime::{
    AssistantHistory, HistoryItem, LoopId, ToolCallId, ToolResultHistory, UserHistory, UserInput,
    UserMessageKind,
};

use super::bucket::{ToolRollupKey, ToolRollupStats, UsageKind};
use super::calendar::{bucket_hour_ms, civil_from_days, compute_streaks, local_parts, now_unix_ms};
use super::query::aggregate_usage;
use super::tracker::{
    INDEX_SCHEMA_VERSION, SessionUsageEntry, SessionUsageLabels, StoredSessionUsage, UsageTracker,
};
use super::{
    UsageAmount, UsageMessageTotals, UsageQueryRequest, UsageRangeKind, UsageTotalCoverage,
};
use crate::storage::testing::delegation_records;
use crate::storage::{HistoryEntry, HistoryRecord, UtilityUsageSample};

fn labels(agent_id: AgentId, session_id: SessionId, ephemeral: bool) -> SessionUsageLabels {
    SessionUsageLabels {
        binding_revision: 0,
        metadata_revision: 0,
        agent_id,
        session_id,
        title: Some("Test Session".into()),
        preview: Some("hello".into()),
        ephemeral,
        created_by_session_id: None,
        last_activity_ms: 1_795_860_000_000,
    }
}

fn entry_from(ephemeral: bool) -> StoredSessionUsage {
    SessionUsageEntry::from_labels(&labels(
        AgentId::new().unwrap(),
        SessionId::new().unwrap(),
        ephemeral,
    ))
}

fn assistant_record(
    sid: SessionId,
    position: u64,
    ts_ms: i64,
    model: ModelRef,
    source: Option<ModelUsageSource>,
    usage: Usage,
    timing: Option<ModelTiming>,
) -> HistoryRecord {
    let mut record = HistoryRecord::at(
        sid,
        position,
        Timestamp::from_unix_milliseconds(ts_ms).unwrap(),
        HistoryEntry::Runtime {
            turn_id: TurnId::new().unwrap(),
            response_index: 0,
            item: HistoryItem::Assistant(AssistantHistory {
                loop_id: LoopId::new().unwrap(),
                request_index: 0,
                model,
                reasoning: ReasoningPreference::Auto,
                content: Vec::new(),
                provider_replay: None,
                finish_reason: ModelFinishReason::Stop,
                usage,
                timing,
            }),
        },
    );
    record.usage_source = source;
    record
}

fn input_record(sid: SessionId, position: u64, ts_ms: i64) -> HistoryRecord {
    let ts = Timestamp::from_unix_milliseconds(ts_ms).unwrap();
    HistoryRecord::at(
        sid,
        position,
        ts,
        HistoryEntry::Input {
            received_at: ts,
            turn_id: TurnId::new().unwrap(),
            message_id: MessageId::new().unwrap(),
            source: MessageSource::User {},
            mode: MessageMode::Steer,
            in_reply_to: None,
            user: UserHistory {
                loop_id: LoopId::new().unwrap(),
                kind: UserMessageKind::Prompt,
                input: UserInput::text("prompt").unwrap(),
            },
        },
    )
}

fn tool_record(
    sid: SessionId,
    position: u64,
    ts_ms: i64,
    name: &str,
    outcome: ToolResultOutcome,
) -> HistoryRecord {
    HistoryRecord::at(
        sid,
        position,
        Timestamp::from_unix_milliseconds(ts_ms).unwrap(),
        HistoryEntry::Runtime {
            turn_id: TurnId::new().unwrap(),
            response_index: 0,
            item: HistoryItem::ToolResult(ToolResultHistory {
                loop_id: LoopId::new().unwrap(),
                request_index: 0,
                call_id: ToolCallId::new("call_1").unwrap(),
                tool_name: name.parse::<ToolName>().unwrap(),
                outcome,
                output: ToolOutput::new("done").unwrap(),
            }),
        },
    )
}

fn turn_finished_record(
    sid: SessionId,
    position: u64,
    ts_ms: i64,
    outcome: TurnOutcome,
) -> HistoryRecord {
    let ts = Timestamp::from_unix_milliseconds(ts_ms).unwrap();
    HistoryRecord::at(
        sid,
        position,
        ts,
        HistoryEntry::TurnFinished {
            remote_delivery: None,
            finished_at: ts,
            requests: 1,
            tool_rounds: 0,
            model_attempts: vec![1],
            turn_id: TurnId::new().unwrap(),
            outcome,
            reason: None,
        },
    )
}

#[test]
fn measured_totals_include_partial_and_utility_without_manufacturing_coverage() {
    let mut session = entry_from(true);
    let sid = session.session_id.clone();
    let turn_id = TurnId::new().unwrap();
    let loop_id = LoopId::new().unwrap();
    let model: ModelRef = "alias/model".parse().unwrap();
    let actual_source = ModelUsageSource {
        provider: "provider".into(),
        credential: ModelCredentialSource::Environment("TEST_LABEL".into()),
    };
    let ordinary = assistant_record(
        sid.clone(),
        0,
        now_unix_ms(),
        model.clone(),
        Some(actual_source.clone()),
        Usage::default()
            .with_cache_read_tokens(Some(40))
            .with_provider_total_tokens(Some(125)),
        Some(ModelTiming {
            first_token_ms: None,
            duration_ms: Some(1600),
        }),
    );
    let mut partial = HistoryRecord::new(
        sid.clone(),
        1,
        HistoryEntry::Partial {
            turn_id,
            loop_id,
            response_index: 1,
            partial: ModelPartial {
                request_index: 1,
                content: Vec::new(),
                incomplete_tool_calls: Vec::new(),
                usage: Some(Usage::default().with_provider_token_parts(Some(7), Some(0))),
                provider_replay: None,
            },
        },
    );
    partial.usage_model = Some(model.clone());
    partial.usage_source = Some(actual_source.clone());
    let mut utility = HistoryRecord::new(sid.clone(), 2, HistoryEntry::UtilityUsage);
    utility.usage_model = Some(model.clone());
    utility.usage_source = Some(actual_source.clone());
    utility.utility_usage = vec![UtilityUsageSample::new(Some(
        Usage::default().with_provider_token_parts(Some(2), Some(1)),
    ))];
    let wire = serde_json::to_vec(&[ordinary, partial, utility]).unwrap();
    let native: Vec<HistoryRecord> = serde_json::from_slice(&wire).unwrap();
    session.ingest(&native);
    let query = |s: &SessionUsageEntry| {
        aggregate_usage(&[(s, None)], &UsageQueryRequest::default(), now_unix_ms())
    };
    let result = query(&session);
    assert_eq!(result.tokens.total, Some(135));
    assert_eq!(result.tokens.total_coverage, None);
    assert_eq!(result.tokens.cache_hit_pct, None);
    assert_eq!(result.rates.avg_ttft_ms, None);
    assert_eq!(result.requests_total, 1);
    assert_eq!(result.partial_usage.unwrap().total, Some(7));
    assert_eq!(result.compaction_usage.unwrap().total, Some(3));
    assert_eq!(result.by_key[0].key_profile, "provider · TEST_LABEL");

    session.ingest(&[assistant_record(
        sid,
        3,
        now_unix_ms(),
        model,
        Some(actual_source),
        Usage::default(),
        None,
    )]);
    let with_unknown = query(&session);
    assert_eq!(with_unknown.tokens.total, Some(135));
    assert_eq!(
        with_unknown.tokens.total_coverage,
        Some(UsageTotalCoverage::Partial)
    );
    assert_eq!(with_unknown.requests_total, 2);
}

#[test]
fn usage_less_partials_do_not_poison_totals_breakdowns_or_models() {
    let mut session = entry_from(true);
    let sid = session.session_id.clone();
    let turn_id = TurnId::new().unwrap();
    let loop_id = LoopId::new().unwrap();
    let model: ModelRef = "cus-resp/gpt-6-luna".parse().unwrap();
    let actual_source = ModelUsageSource {
        provider: "cus-resp".into(),
        credential: ModelCredentialSource::Inline,
    };
    let response = assistant_record(
        sid.clone(),
        0,
        now_unix_ms(),
        model.clone(),
        Some(actual_source.clone()),
        Usage::new(6_000, 300, 100)
            .with_cache_read_tokens(Some(4_000))
            .with_cache_write_tokens(Some(0))
            .with_provider_total_tokens(Some(10_400)),
        None,
    );
    let empty_partial = HistoryRecord::new(
        sid.clone(),
        1,
        HistoryEntry::Partial {
            turn_id: turn_id.clone(),
            loop_id,
            response_index: 1,
            partial: ModelPartial {
                request_index: 1,
                content: Vec::new(),
                incomplete_tool_calls: Vec::new(),
                usage: None,
                provider_replay: None,
            },
        },
    );
    session.ingest(&[response, empty_partial]);
    assert_eq!(session.model_rollups.len(), 1);

    let clean = aggregate_usage(
        &[(&session, None)],
        &UsageQueryRequest::default(),
        now_unix_ms(),
    );
    assert_eq!(clean.tokens.total, Some(10_400));
    assert_eq!(clean.tokens.total_coverage, None);
    assert_eq!(clean.tokens.input, Some(6_000));
    assert_eq!(clean.tokens.output, Some(300));
    assert_eq!(clean.tokens.generated_output, Some(400));
    assert_eq!(clean.tokens.cache_read, Some(4_000));
    assert!((clean.tokens.cache_hit_pct.unwrap() - 40.0).abs() < 1e-6);
    assert_eq!(clean.partial_usage, None);
    assert!(!clean.available_models.iter().any(|m| m == "unknown"));
    assert!(!clean.by_model.iter().any(|m| m.model == "unknown"));
    assert!(
        !clean
            .by_key
            .iter()
            .any(|k| k.key_profile.contains("unknown"))
    );

    let mut metered_partial = HistoryRecord::new(
        sid,
        2,
        HistoryEntry::Partial {
            turn_id,
            loop_id,
            response_index: 2,
            partial: ModelPartial {
                request_index: 2,
                content: Vec::new(),
                incomplete_tool_calls: Vec::new(),
                usage: Some(Usage::default().with_provider_token_parts(Some(10), Some(5))),
                provider_replay: None,
            },
        },
    );
    metered_partial.usage_model = Some(model);
    metered_partial.usage_source = Some(actual_source);
    session.ingest(&[metered_partial]);

    let with_metered = aggregate_usage(
        &[(&session, None)],
        &UsageQueryRequest::default(),
        now_unix_ms(),
    );
    assert_eq!(with_metered.tokens.total, Some(10_415));
    assert_eq!(with_metered.tokens.total_coverage, None);
    assert_eq!(with_metered.tokens.input, Some(6_000));
    assert_eq!(with_metered.tokens.generated_output, Some(405));
    assert_eq!(with_metered.tokens.cache_read, Some(4_000));
    assert!((with_metered.tokens.cache_hit_pct.unwrap() - 40.0).abs() < 1e-6);
    assert_eq!(
        with_metered.partial_usage,
        Some(UsageAmount {
            total: Some(15),
            total_coverage: None,
        })
    );
}

#[test]
fn push_ingestion_is_idempotent_across_overlapping_and_replayed_slices() {
    let mut tracker = UsageTracker::new_ready();
    let agent_id = AgentId::new().unwrap();
    let sid = SessionId::new().unwrap();
    let lbl = labels(agent_id.clone(), sid.clone(), false);
    let model: ModelRef = "cus-resp/gpt-6-luna".parse().unwrap();
    let t0 = 1_795_860_000_000;

    let r0 = input_record(sid.clone(), 0, t0);
    let r1 = assistant_record(
        sid.clone(),
        1,
        t0 + 1_000,
        model.clone(),
        None,
        Usage::new(100, 50, 0).with_provider_total_tokens(Some(150)),
        None,
    );
    let r2 = tool_record(
        sid.clone(),
        2,
        t0 + 2_000,
        "bash",
        ToolResultOutcome::Success,
    );
    let r3 = turn_finished_record(sid.clone(), 3, t0 + 3_000, TurnOutcome::Completed);

    tracker.record_records(&lbl, &[r0.clone(), r1.clone()]);
    assert!(tracker.dirty);
    let (generation, _) = tracker.snapshot_for_flush().unwrap();
    tracker.mark_flushed(generation);
    tracker.record_records(&lbl, &[r0.clone(), r1.clone()]);
    assert!(
        tracker.snapshot_for_flush().is_none(),
        "replayed facts need no write"
    );
    // Replay [r0, r1] + append r2, then replay [r1, r2] + append r3.
    tracker.record_records(&lbl, &[r0, r1.clone(), r2.clone()]);
    tracker.record_records(&lbl, &[r1, r2, r3]);
    assert!(
        tracker.snapshot_for_flush().is_some(),
        "new positions need a write"
    );

    let key = UsageTracker::session_key(&sid);
    let entry = tracker.sessions.get(&key).unwrap();
    assert_eq!(entry.ingested_records, 4);
    assert_eq!(entry.last_activity_ms, t0 + 3_000);
    assert_eq!(entry.messages.user, 1);
    assert_eq!(entry.messages.assistant, 1);
    assert_eq!(entry.messages.tool, 1);
    assert_eq!(entry.turns_total, 1);

    let res = tracker.query(&UsageQueryRequest::default(), t0 + 5_000, &[]);
    assert_eq!(res.tokens.total, Some(150));
    assert_eq!(res.requests_total, 1);
    assert_eq!(res.by_tool.len(), 1);
    assert_eq!(res.by_tool[0].calls, 1);
    assert_eq!(res.by_tool[0].ok, 1);

    let (generation, _) = tracker.snapshot_for_flush().unwrap();
    tracker.mark_flushed(generation);
    let mut renamed = lbl;
    renamed.title = Some("renamed after ingestion".into());
    tracker.record_records(&renamed, &[]);
    let (generation, snapshot) = tracker.snapshot_for_flush().unwrap();
    let snapshot = serde_json::to_value(snapshot).unwrap();
    assert_eq!(
        snapshot["sessions"][&key]["title"],
        "renamed after ingestion"
    );
    tracker.mark_flushed(generation);
    tracker.record_records(&renamed, &[]);
    assert!(
        tracker.snapshot_for_flush().is_none(),
        "unchanged labels need no write"
    );
}

#[test]
fn delegation_is_counted_only_on_the_launching_tool_even_after_replay() {
    let mut entry = entry_from(false);
    let rows = delegation_records(
        SessionRef {
            agent_id: entry.agent_id.clone(),
            session_id: entry.session_id.clone(),
        },
        0,
    );
    let mut inherited = entry.clone();
    inherited.inherited_history_len = 1;
    inherited.ingest(&rows);
    assert_eq!(inherited.delegated_tasks, 0);
    entry.ingest(&rows[..1]);
    assert_eq!(entry.delegated_tasks, 1);
    entry.ingest(&rows);
    assert_eq!(entry.delegated_tasks, 1);
    assert_eq!(entry.messages.user, 1);
    assert_eq!(entry.ingested_records, 2);
}

#[test]
fn offline_v8_migration_recounts_only_confirmed_owned_launches_and_resumes_at_watermark() {
    use serde_json::json;

    let dir = tempfile::tempdir().unwrap();
    let labels = labels(AgentId::new().unwrap(), SessionId::new().unwrap(), false);
    let parent = SessionRef {
        agent_id: labels.agent_id.clone(),
        session_id: labels.session_id.clone(),
    };
    let [inherited, _] = delegation_records(parent.clone(), 0);
    let assistant = assistant_record(
        parent.session_id.clone(),
        1,
        labels.last_activity_ms,
        "test/model".parse().unwrap(),
        None,
        Usage::new(10, 5, 0).with_provider_total_tokens(Some(15)),
        None,
    );
    let [launch, result] = delegation_records(parent.clone(), 2);
    let [tail, _] = delegation_records(parent, 4);
    let history = [inherited, assistant, launch, result, tail];
    let mut entry = SessionUsageEntry::from_labels(&labels);
    entry.inherited_history_len = 1;
    entry.ingest(&history[..4]);
    let key = labels.session_id.to_string();
    let mut old = json!(super::index::UsageIndexFile::from_sessions(
        std::iter::once((&key, &entry))
    ));
    old["schema_version"] = json!(8);
    let row = &mut old["sessions"][&key];
    row["delegated_by"] = json!(null);
    row["is_delegated"] = json!(false);
    row["delegated_tasks"] = json!(
        history[1..4]
            .iter()
            .map(|r| r.delegations.len())
            .sum::<usize>()
    );
    assert_eq!(row["delegated_tasks"], 2);
    let path = dir.path().join("usage/index.json");
    fs::create_dir(dir.path().join("usage")).unwrap();
    fs::write(&path, old.to_string()).unwrap();
    assert!(super::read_index_file(dir.path()).is_err());

    // Offline conversion operates on the original ledger, not a rebuilt index.
    let mut migrated: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let row = migrated["sessions"][&key].as_object_mut().unwrap();
    row.remove("delegated_by").unwrap();
    row.remove("is_delegated").unwrap();
    let window =
        row["inherited_history_len"].as_u64().unwrap()..row["ingested_records"].as_u64().unwrap();
    let launches = history
        .iter()
        .filter(|r| window.contains(&r.position))
        .filter(|r| {
            matches!(
                r.entry,
                HistoryEntry::Runtime {
                    item: HistoryItem::ToolResult(_),
                    ..
                }
            )
        })
        .map(|r| r.delegations.len())
        .sum::<usize>();
    row.insert("delegated_tasks".into(), json!(launches));
    migrated["schema_version"] = json!(9);
    fs::write(&path, migrated.to_string()).unwrap();

    let mut tracker = UsageTracker::default();
    assert!(tracker.load_if_needed(Some(dir.path())).unwrap());
    let saved = &tracker.sessions[&key];
    assert_eq!(saved.delegated_tasks, 1);
    assert_eq!(saved.inherited_history_len, 1);
    assert_eq!(saved.ingested_records, 4);
    assert_eq!(saved.model_rollups, entry.model_rollups);
    assert_eq!(saved.tool_rollups, entry.tool_rollups);
    tracker.record_records(&labels, &history[..4]);
    assert_eq!(tracker.sessions[&key].delegated_tasks, 1);
    assert!(!tracker.dirty);
    tracker.record_records(&labels, &history);
    assert_eq!(tracker.sessions[&key].delegated_tasks, 2);
    assert_eq!(tracker.sessions[&key].ingested_records, 5);
}

#[test]
fn ephemeral_retirement_strips_labels_or_drops_empty_and_persists_in_v9() {
    let dir = tempfile::tempdir().unwrap();
    let mut tracker = UsageTracker::default();
    assert!(!tracker.load_if_needed(Some(dir.path())).unwrap());
    assert!(!tracker.is_loaded());
    tracker.finish_bootstrap();
    assert!(tracker.is_loaded());

    let agent_id = AgentId::new().unwrap();
    let empty_eph = SessionId::new().unwrap();
    let active_eph = SessionId::new().unwrap();
    let main_id = SessionId::new().unwrap();

    // Empty ephemeral shell is removed on retire and skipped on flush.
    let empty_lbl = labels(agent_id.clone(), empty_eph.clone(), true);
    tracker.sync_labels(&empty_lbl);
    assert!(!tracker.dirty);
    tracker.retire_ephemeral(&empty_eph);
    assert!(
        !tracker
            .sessions
            .contains_key(&UsageTracker::session_key(&empty_eph))
    );

    // Active ephemeral subagent retains rollups, loses labels on retire, and persists in index.json.
    let mut active_lbl = labels(agent_id, active_eph.clone(), true);
    active_lbl.created_by_session_id = Some(main_id.clone());
    active_lbl.title = Some("Subagent Title".into());

    let model: ModelRef = "cus-resp/gpt-6-luna".parse().unwrap();
    let src = ModelUsageSource {
        provider: "cus-resp".into(),
        credential: ModelCredentialSource::Environment("CUS_RESP_API_KEY".into()),
    };
    let t0 = 1_795_860_010_000;
    tracker.record_records(
        &active_lbl,
        &[
            input_record(active_eph.clone(), 0, t0),
            assistant_record(
                active_eph.clone(),
                1,
                t0 + 1_000,
                model,
                Some(src),
                Usage::from_optional(Some(500), Some(100), None)
                    .with_cache_read_tokens(Some(2_000)),
                Some(ModelTiming {
                    first_token_ms: Some(600),
                    duration_ms: Some(2_600),
                }),
            ),
            tool_record(
                active_eph.clone(),
                2,
                t0 + 2_000,
                "bash",
                ToolResultOutcome::Success,
            ),
        ],
    );
    tracker.retire_ephemeral(&active_eph);
    tracker.flush(Some(dir.path())).unwrap();
    assert!(!tracker.dirty);
    assert!(!dir.path().join("usage/ephemeral.jsonl").exists());

    let index_json = fs::read_to_string(dir.path().join("usage/index.json")).unwrap();
    assert!(index_json.contains(&format!("\"schema_version\":{INDEX_SCHEMA_VERSION}")));
    assert!(!index_json.contains("\"delegation_root\""));
    assert!(!index_json.contains("\"delegated_by\""));
    assert!(!index_json.contains("\"is_delegated\""));
    assert!(!index_json.contains("\"member_name\""));
    assert!(!index_json.contains("Subagent Title"));
    assert!(!index_json.contains("agent_name"));

    let mut reloaded = UsageTracker::default();
    assert!(reloaded.load_if_needed(Some(dir.path())).unwrap());
    let tree = reloaded.query(
        &UsageQueryRequest {
            root_session: Some(main_id.clone()),
            include_delegated: true,
            ..UsageQueryRequest::default()
        },
        t0 + 10_000,
        &[],
    );
    assert_eq!(tree.sessions_total, 1);
    assert_eq!(tree.delegated_sessions, 1);
    assert_eq!(tree.tokens.total, Some(2_600));
    assert_eq!(tree.top_sessions[0].title, None);
    assert!(tree.top_sessions[0].ephemeral);
    assert!(tree.top_sessions[0].is_delegated);
    assert_eq!(tree.top_sessions[0].created_by_session_id, Some(main_id));
}

#[test]
fn creation_tree_survives_memory_retirement_and_excludes_independent_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let agent = AgentId::new().unwrap();
    let root = labels(agent.clone(), SessionId::new().unwrap(), false);
    let mut child = labels(agent.clone(), SessionId::new().unwrap(), true);
    let mut grandchild = labels(agent.clone(), SessionId::new().unwrap(), true);
    let independent = labels(agent, SessionId::new().unwrap(), false);
    let now = root.last_activity_ms;
    let mut tracker = UsageTracker::default();
    tracker.sync_labels(&child);
    child.created_by_session_id = Some(root.session_id.clone());
    grandchild.created_by_session_id = Some(child.session_id.clone());
    for (session, total) in [
        (&root, 10),
        (&child, 20),
        (&grandchild, 40),
        (&independent, 80),
    ] {
        tracker.record_records(
            session,
            &[assistant_record(
                session.session_id.clone(),
                0,
                now,
                "test/model".parse().unwrap(),
                None,
                Usage::new(total, 0, 0).with_provider_total_tokens(Some(total)),
                None,
            )],
        );
    }
    tracker.retire_ephemeral(&child.session_id);
    tracker.retire_ephemeral(&grandchild.session_id);
    tracker.flush(Some(dir.path())).unwrap();
    let mut reloaded = UsageTracker::default();
    assert!(reloaded.load_if_needed(Some(dir.path())).unwrap());
    let mut request = UsageQueryRequest {
        root_session: Some(root.session_id.clone()),
        ..Default::default()
    };
    let tree = reloaded.query(&request, now, &[]);
    assert_eq!(tree.sessions_total, 3);
    assert_eq!(tree.delegated_sessions, 2);
    assert_eq!(tree.tokens.total, Some(70));
    assert!(
        tree.top_sessions
            .iter()
            .all(|row| row.session_id != independent.session_id)
    );
    request.include_delegated = false;
    let root_only = reloaded.query(&request, now, &[]);
    assert_eq!(root_only.sessions_total, 1);
    assert_eq!(root_only.tokens.total, Some(10));
    request.root_session = None;
    let fixed = reloaded.query(&request, now, &[]);
    assert_eq!(fixed.sessions_total, 2);
    assert_eq!(fixed.tokens.total, Some(90));
    assert!(fixed.top_sessions.iter().all(|row| !row.is_delegated));
}

#[test]
fn creation_tree_precedes_model_filters_and_exact_session_overrides_root() {
    let mut tracker = UsageTracker::new_ready();
    let root = SessionId::new().unwrap();
    let mut middle = labels(AgentId::new().unwrap(), SessionId::new().unwrap(), false);
    middle.created_by_session_id = Some(root.clone());
    let mut leaf = labels(AgentId::new().unwrap(), SessionId::new().unwrap(), false);
    leaf.created_by_session_id = Some(middle.session_id.clone());
    let now = middle.last_activity_ms;
    for (session, model) in [(&middle, "test/middle"), (&leaf, "test/leaf")] {
        tracker.record_records(
            session,
            &[assistant_record(
                session.session_id.clone(),
                0,
                now,
                model.parse().unwrap(),
                None,
                Usage::new(10, 1, 0),
                None,
            )],
        );
    }
    let mut request = UsageQueryRequest {
        root_session: Some(root),
        model: Some("test/leaf".into()),
        ..Default::default()
    };
    let filtered = tracker.query(&request, now, &[]);
    assert_eq!(filtered.sessions_total, 1);
    assert_eq!(filtered.top_sessions[0].session_id, leaf.session_id);
    assert_eq!(
        filtered.top_sessions[0].created_by_session_id,
        Some(middle.session_id)
    );
    request.session = Some(leaf.session_id.clone());
    request.model = None;
    request.include_delegated = false;
    let exact = tracker.query(&request, now, &[]);
    assert_eq!(exact.sessions_total, 1);
    assert_eq!(exact.top_sessions[0].session_id, leaf.session_id);
}

#[test]
fn recovery_faults_follow_the_same_descendants_as_usage_even_without_ledger_rows() {
    use minicore_host_protocol::{Fault, FaultKind};
    let agent = AgentId::new().unwrap();
    let root = labels(agent.clone(), SessionId::new().unwrap(), false);
    let mut middle = labels(agent.clone(), SessionId::new().unwrap(), true);
    middle.created_by_session_id = Some(root.session_id.clone());
    let mut leaf = labels(agent.clone(), SessionId::new().unwrap(), false);
    leaf.created_by_session_id = Some(middle.session_id.clone());
    let unrelated = labels(agent, SessionId::new().unwrap(), false);
    let now = root.last_activity_ms;
    let mut ledger = UsageTracker::new_ready();
    ledger.record_records(&middle, &[input_record(middle.session_id.clone(), 0, now)]);
    ledger.retire_ephemeral(&middle.session_id);
    let failure = Fault::new(FaultKind::SessionHistoryLoadFailed, "grandchild recovery");
    let mut faults = BTreeMap::from([
        (leaf.session_id.clone(), failure.clone()),
        (
            unrelated.session_id.clone(),
            Fault::new(FaultKind::SessionHistoryLoadFailed, "unrelated"),
        ),
    ]);
    let mut request = UsageQueryRequest {
        root_session: Some(root.session_id.clone()),
        ..Default::default()
    };
    let live = [root, leaf, unrelated];
    let query = |request: &UsageQueryRequest, faults: &BTreeMap<SessionId, Fault>| {
        ledger.query_checked(request, now, &live, faults)
    };
    let fault = query(&request, &faults).unwrap_err();
    assert_eq!(fault.message(), failure.message());
    let mut independent = live.clone();
    independent[1].created_by_session_id = None;
    assert!(
        ledger
            .query_checked(&request, now, &independent, &faults)
            .is_ok()
    );
    request.include_delegated = false;
    assert!(query(&request, &faults).is_ok());
    request.include_delegated = true;
    faults.remove(&live[1].session_id);
    let result = query(&request, &faults).unwrap();
    assert_eq!(result.messages.user, 1);
}

#[test]
fn deleted_unmetered_creator_keeps_descendant_usage_and_recovery_faults_after_reload() {
    use minicore_host_protocol::{Fault, FaultKind};

    let dir = tempfile::tempdir().unwrap();
    let root = SessionId::new().unwrap();
    let mut middle = labels(AgentId::new().unwrap(), SessionId::new().unwrap(), false);
    middle.created_by_session_id = Some(root.clone());
    let [launch, _] = delegation_records(
        SessionRef {
            agent_id: middle.agent_id.clone(),
            session_id: middle.session_id.clone(),
        },
        0,
    );
    let child = &launch.delegations[0].child;
    let mut leaf = labels(child.agent_id.clone(), child.session_id.clone(), false);
    leaf.created_by_session_id = Some(middle.session_id.clone());
    let now = leaf.last_activity_ms;
    let mut ledger = UsageTracker::new_ready();
    ledger.record_records(&middle, &[launch]);
    ledger.record_records(
        &leaf,
        &[assistant_record(
            leaf.session_id.clone(),
            0,
            now,
            "test/leaf".parse().unwrap(),
            None,
            Usage::new(12, 3, 0).with_provider_total_tokens(Some(15)),
            None,
        )],
    );
    ledger.flush(Some(dir.path())).unwrap();
    assert!(ledger.anonymize_deleted(&middle.session_id));
    ledger.flush(Some(dir.path())).unwrap();
    let mut reloaded = UsageTracker::default();
    assert!(reloaded.load_if_needed(Some(dir.path())).unwrap());
    let bridge = &reloaded.sessions[middle.session_id.as_str()];
    assert!(bridge.deleted && bridge.title.is_none() && bridge.preview.is_none());
    assert!(bridge.model_rollups.is_empty());
    assert_eq!(bridge.tool_rollups.len(), 1);
    assert_eq!(bridge.delegated_tasks, 1);
    let mut request = UsageQueryRequest {
        root_session: Some(root),
        ..Default::default()
    };
    let result = reloaded.query(&request, now, &[]);
    assert_eq!(result.tokens.total, Some(15));
    assert_eq!(result.sessions_total, 1);
    assert_eq!(result.top_sessions[0].session_id, leaf.session_id);
    assert!(result.by_tool.is_empty(), "deleted creator is out of scope");
    let failure = Fault::new(FaultKind::SessionHistoryLoadFailed, "leaf history failed");
    let faults = BTreeMap::from([(leaf.session_id.clone(), failure.clone())]);
    assert_eq!(
        reloaded
            .query_checked(&request, now, &[], &faults)
            .unwrap_err(),
        failure
    );
    request.include_delegated = false;
    assert!(reloaded.query_checked(&request, now, &[], &faults).is_ok());
}

#[test]
fn deletion_preserves_referenced_shells_and_unmetered_activity_independently() {
    let dir = tempfile::tempdir().unwrap();
    let agent = AgentId::new().unwrap();
    let mut bridge = labels(agent.clone(), SessionId::new().unwrap(), true);
    bridge.created_by_session_id = Some(SessionId::new().unwrap());
    let mut leaf = labels(agent.clone(), SessionId::new().unwrap(), false);
    leaf.created_by_session_id = Some(bridge.session_id.clone());
    let input_only = labels(agent, SessionId::new().unwrap(), false);
    let mut ledger = UsageTracker::new_ready();
    ledger.sync_labels(&bridge);
    ledger.sync_labels(&leaf);
    ledger.record_records(
        &input_only,
        &[input_record(
            input_only.session_id.clone(),
            0,
            input_only.last_activity_ms,
        )],
    );
    ledger.anonymize_deleted_agent(
        &[bridge.session_id.clone(), input_only.session_id.clone()].into(),
    );
    ledger.flush(Some(dir.path())).unwrap();
    let saved = super::read_index_file(dir.path()).unwrap().unwrap();
    let link = &saved[bridge.session_id.as_str()];
    assert!(link.deleted && link.title.is_none() && link.preview.is_none());
    assert_eq!(link.created_by_session_id, bridge.created_by_session_id);
    assert_eq!(saved[input_only.session_id.as_str()].messages.user, 1);
}

#[test]
fn deleted_session_and_agent_anonymization_preserve_rollups_across_reload() {
    let dir = tempfile::tempdir().unwrap();
    let mut tracker = UsageTracker::default();
    let agent_a = AgentId::new().unwrap();
    let agent_b = AgentId::new().unwrap();
    let sid_used = SessionId::new().unwrap();
    let sid_empty = SessionId::new().unwrap();
    let sid_b = SessionId::new().unwrap();
    let t0 = 1_795_860_000_000;
    let model: ModelRef = "cus-resp/gpt-6-luna".parse().unwrap();

    let mut lbl_used = labels(agent_a.clone(), sid_used.clone(), false);
    lbl_used.title = Some("Secret Title".into());
    lbl_used.preview = Some("Secret Preview".into());
    tracker.record_records(
        &lbl_used,
        &[assistant_record(
            sid_used.clone(),
            0,
            t0,
            model.clone(),
            None,
            Usage::new(300, 100, 0).with_provider_total_tokens(Some(400)),
            None,
        )],
    );
    tracker.sync_labels(&labels(agent_a.clone(), sid_empty.clone(), false));

    let mut lbl_b = labels(agent_b.clone(), sid_b.clone(), false);
    lbl_b.title = Some("Agent B Session".into());
    tracker.record_records(
        &lbl_b,
        &[assistant_record(
            sid_b.clone(),
            0,
            t0,
            model,
            None,
            Usage::new(500, 100, 0).with_provider_total_tokens(Some(600)),
            None,
        )],
    );

    tracker.anonymize_deleted_agent(&[sid_empty.clone(), sid_used.clone()].into());
    assert!(
        !tracker
            .sessions
            .contains_key(&UsageTracker::session_key(&sid_empty))
    );
    let used_entry = tracker
        .sessions
        .get(&UsageTracker::session_key(&sid_used))
        .unwrap();
    assert!(used_entry.deleted);
    assert_eq!(used_entry.title, None);
    assert_eq!(used_entry.preview, None);

    // Late apply_labels on a deleted entry must not resurrect labels.
    tracker.sync_labels(&lbl_used);
    assert_eq!(
        tracker
            .sessions
            .get(&UsageTracker::session_key(&sid_used))
            .unwrap()
            .title,
        None
    );

    tracker.flush(Some(dir.path())).unwrap();
    let index_json = fs::read_to_string(dir.path().join("usage/index.json")).unwrap();
    assert!(!index_json.contains("Secret Title"));
    assert!(!index_json.contains("Secret Preview"));

    let mut reloaded = UsageTracker::default();
    assert!(reloaded.load_if_needed(Some(dir.path())).unwrap());

    // Global query still includes deleted session's tokens, while excluding it from top_sessions.
    let global = reloaded.query(&UsageQueryRequest::default(), t0 + 1_000, &[]);
    assert_eq!(global.tokens.total, Some(1_000));
    assert_eq!(global.sessions_total, 2);
    assert_eq!(global.top_sessions.len(), 1);
    assert_eq!(global.top_sessions[0].session_id, sid_b);

    // Scoped session query excludes deleted sessions completely.
    let scoped = reloaded.query(
        &UsageQueryRequest {
            session: Some(sid_used),
            ..UsageQueryRequest::default()
        },
        t0 + 1_000,
        &[],
    );
    assert_eq!(scoped.tokens.total, None);
    assert_eq!(scoped.sessions_total, 0);
}

#[test]
fn load_if_needed_rejects_legacy_schema_and_flush_failure_preserves_dirty() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir_all(dir.path().join("usage")).unwrap();
    let path = dir.path().join("usage/index.json");
    let mut tracker = UsageTracker::default();
    for version in [4, 6, 7, 8, 10] {
        let bytes = serde_json::to_vec(&serde_json::json!({
            "schema_version": version,
            "sessions": {"legacy": {"delegation_root": null, "member_name": null}},
            "model_rollups": [], "tool_rollups": []
        }))
        .unwrap();
        fs::write(&path, &bytes).unwrap();
        let err = tracker.load_if_needed(Some(dir.path())).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            err.to_string()
                .contains(&format!("unsupported usage index schema version {version}"))
        );
        assert!(!tracker.is_loaded());
        assert!(tracker.sessions.is_empty());
        assert!(tracker.snapshot_for_flush().is_none());
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }

    // Corrupt JSON also errors explicitly without marking loaded.
    fs::write(dir.path().join("usage/index.json"), b"{not valid json").unwrap();
    let err = tracker.load_if_needed(Some(dir.path())).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(!tracker.is_loaded());

    // None data_root loads immediately as Ok(true).
    let mut mem = UsageTracker::default();
    assert!(mem.load_if_needed(None).unwrap());
    assert!(mem.is_loaded());

    // Flush error leaves dirty = true.
    let mut bad = UsageTracker::default();
    let agent_id = AgentId::new().unwrap();
    let sid = SessionId::new().unwrap();
    bad.sync_labels(&labels(agent_id, sid, false));
    assert!(bad.dirty);
    fs::remove_file(dir.path().join("usage/index.json")).unwrap();
    fs::create_dir(dir.path().join("usage/index.json")).unwrap();
    assert!(bad.flush(Some(dir.path())).is_err());
    assert!(bad.dirty);
}

#[test]
fn index_persists_compact_rollups_and_extra_empty_live_scoped_query() {
    let dir = tempfile::tempdir().unwrap();
    let agent_id = AgentId::new().unwrap();
    let main_id = SessionId::new().unwrap();
    let live_empty_id = SessionId::new().unwrap();

    let mut tracker = UsageTracker::default();
    let main_lbl = labels(agent_id.clone(), main_id.clone(), false);
    let src = ModelUsageSource {
        provider: "cus-resp".into(),
        credential: ModelCredentialSource::Environment("CUS_RESP_API_KEY".into()),
    };
    let t0 = 1_795_860_000_000;
    let model: ModelRef = "cus-resp/gpt-6-luna".parse().unwrap();
    tracker.record_records(
        &main_lbl,
        &[
            assistant_record(
                main_id.clone(),
                0,
                t0,
                model.clone(),
                Some(src.clone()),
                Usage::new(1_000, 200, 50)
                    .with_cache_read_tokens(Some(4_000))
                    .with_cache_write_tokens(Some(100)),
                Some(ModelTiming {
                    first_token_ms: Some(800),
                    duration_ms: Some(3_800),
                }),
            ),
            assistant_record(
                main_id.clone(),
                1,
                t0 + 60_000,
                model,
                Some(src),
                Usage::new(1_000, 200, 50)
                    .with_cache_read_tokens(Some(4_000))
                    .with_cache_write_tokens(Some(100)),
                Some(ModelTiming {
                    first_token_ms: Some(800),
                    duration_ms: Some(3_800),
                }),
            ),
        ],
    );
    let main_key = UsageTracker::session_key(&main_id);
    assert_eq!(tracker.sessions[&main_key].model_rollups.len(), 1);
    tracker.flush(Some(dir.path())).unwrap();

    let mut reloaded = UsageTracker::default();
    assert!(reloaded.load_if_needed(Some(dir.path())).unwrap());
    let live_empty_lbl = labels(agent_id.clone(), live_empty_id.clone(), false);
    let res = reloaded.query(
        &UsageQueryRequest {
            session: Some(live_empty_id),
            ..UsageQueryRequest::default()
        },
        t0 + 80_000,
        &[live_empty_lbl],
    );
    assert_eq!(res.sessions_total, 0);
    assert_eq!(res.tokens.total, None);
    assert_eq!(res.messages, UsageMessageTotals::default());
}

#[test]
fn timezone_streaks_and_multi_dimensional_filters_work_consistently() {
    assert_eq!(civil_from_days(0), (1970, 1, 1));
    assert_eq!(civil_from_days(20_785), (2026, 11, 28));

    // 2026-11-28 23:30:00 UTC -> UTC+8 is 2026-11-29 07:30:00 local!
    let utc_ms = 1_795_908_600_000;
    let (days_utc, y_u, m_u, d_u, h_u) = local_parts(utc_ms, 0);
    let (days_p8, y_8, m_8, d_8, h_8) = local_parts(utc_ms, 480);
    assert_eq!((y_u, m_u, d_u, h_u), (2026, 11, 28, 23));
    assert_eq!((y_8, m_8, d_8, h_8), (2026, 11, 29, 7));
    assert_eq!(days_p8, days_utc + 1);

    let mut daily = BTreeMap::new();
    daily.insert(days_p8 - 5, ());
    daily.insert(days_p8 - 4, ());
    daily.insert(days_p8 - 3, ());
    daily.insert(days_p8 - 1, ());
    daily.insert(days_p8, ());
    assert_eq!(compute_streaks(days_p8, &daily), (2, 3));
    assert_eq!(compute_streaks(days_p8 + 2, &daily), (0, 3));

    let mut tracker = UsageTracker::default();
    let agent_id = AgentId::new().unwrap();
    let s1 = SessionId::new().unwrap();
    let s2 = SessionId::new().unwrap();
    let src_a = ModelUsageSource {
        provider: "prov-a".into(),
        credential: ModelCredentialSource::Environment("KEY_A".into()),
    };
    let src_b = ModelUsageSource {
        provider: "prov-b".into(),
        credential: ModelCredentialSource::Environment("KEY_B".into()),
    };

    let l1 = labels(agent_id.clone(), s1.clone(), false);
    let mut l2 = labels(agent_id, s2.clone(), false);
    l2.created_by_session_id = Some(s1.clone());

    tracker.record_records(
        &l1,
        &[assistant_record(
            s1,
            0,
            utc_ms,
            "m/a".parse().unwrap(),
            Some(src_a),
            Usage::new(100, 20, 0).with_provider_total_tokens(Some(120)),
            None,
        )],
    );
    tracker.record_records(
        &l2,
        &[assistant_record(
            s2,
            0,
            utc_ms - 10 * 86_400_000,
            "m/b".parse().unwrap(),
            Some(src_b),
            Usage::new(200, 40, 0).with_provider_total_tokens(Some(240)),
            None,
        )],
    );

    // Days7 at UTC+8 includes only s1.
    let days7 = tracker.query(
        &UsageQueryRequest {
            range: UsageRangeKind::Days7,
            tz_offset_minutes: 480,
            ..UsageQueryRequest::default()
        },
        utc_ms,
        &[],
    );
    assert_eq!(days7.tokens.total, Some(120));
    assert_eq!(days7.today_date, "2026-11-29");
    assert_eq!(days7.available_models, vec!["m/a", "m/b"]);

    // Key profile filter selects s2.
    let by_key = tracker.query(
        &UsageQueryRequest {
            key_profile: Some("prov-b · KEY_B".into()),
            ..UsageQueryRequest::default()
        },
        utc_ms,
        &[],
    );
    assert_eq!(by_key.tokens.total, Some(240));
    assert_eq!(by_key.sessions_total, 1);

    // Date drilldown filters top_sessions while keeping totals for range.
    let drilled = tracker.query(
        &UsageQueryRequest {
            date: Some("2026-11-29".into()),
            tz_offset_minutes: 480,
            ..UsageQueryRequest::default()
        },
        utc_ms,
        &[],
    );
    assert_eq!(drilled.tokens.total, Some(360));
    assert_eq!(drilled.top_sessions.len(), 1);
    assert_eq!(drilled.top_sessions[0].model, "m/a");
}

#[test]
fn zero_placeholder_acp_waves_do_not_inflate_requests_or_rpm() {
    let mut session = entry_from(true);
    let placeholder = Usage::new(0, 0, 0)
        .with_cache_read_tokens(Some(0))
        .with_cache_write_tokens(Some(0))
        .with_provider_total_tokens(Some(0))
        .with_provider_token_parts(Some(0), Some(0));
    session.record_model_call(
        1_795_860_000_000,
        "gemini-4-hydrogen".into(),
        None,
        UsageKind::Response,
        placeholder,
        None,
    );
    assert!(session.model_rollups.is_empty());

    let metered = Usage::new(1_000, 300, 200)
        .with_cache_read_tokens(Some(9_000))
        .with_cache_write_tokens(Some(0))
        .with_provider_total_tokens(Some(10_500))
        .with_provider_token_parts(Some(10_000), Some(500));
    session.record_model_call(
        1_795_860_005_000,
        "gemini-4-hydrogen".into(),
        None,
        UsageKind::Response,
        metered,
        None,
    );
    assert_eq!(session.model_rollups.len(), 1);
    let tool_entry = session.tool_rollups.entry(ToolRollupKey {
        bucket_hour_ms: bucket_hour_ms(1_795_860_005_000),
        tool_name: "bash".into(),
    });
    tool_entry.or_insert(ToolRollupStats {
        calls: 1,
        succeeded: 1,
    });
    assert_eq!(session.tool_rollups.len(), 1);
}

#[test]
fn external_profile_requests_do_not_pollute_speed_or_ttft_rates() {
    let mut session = entry_from(true);
    let source = ModelUsageSource {
        provider: "agy".into(),
        credential: ModelCredentialSource::Profile("default".into()),
    };
    session.record_model_call(
        1_795_860_000_000,
        "gemini-4-neon".into(),
        Some(&source),
        UsageKind::Response,
        Usage::new(1_000, 500, 500)
            .with_cache_read_tokens(Some(9_000))
            .with_cache_write_tokens(Some(0))
            .with_provider_total_tokens(Some(11_000))
            .with_provider_token_parts(Some(10_000), Some(1_000)),
        Some(ModelTiming {
            first_token_ms: Some(2_000),
            duration_ms: Some(12_000),
        }),
    );
    let res = aggregate_usage(
        &[(&session, None)],
        &UsageQueryRequest::default(),
        1_795_860_015_000,
    );
    assert_eq!(res.rates.avg_ttft_ms, None);
    assert_eq!(res.rates.speed_tok_s, None);
}

#[test]
fn cross_session_and_multi_model_peak_rates_merge_by_natural_minute() {
    let dir = tempfile::tempdir().unwrap();
    let mut tracker = UsageTracker::new_ready();
    let agent_id = AgentId::new().unwrap();
    let s1 = SessionId::new().unwrap();
    let s2 = SessionId::new().unwrap();
    let src = ModelUsageSource {
        provider: "prov".into(),
        credential: ModelCredentialSource::Environment("API_KEY".into()),
    };
    let t0 = 1_795_860_000_000; // aligned to exact minute boundary
    let m_a: ModelRef = "prov/model-a".parse().unwrap();
    let m_b: ModelRef = "prov/model-b".parse().unwrap();

    // Session 1 sends model-a (1000 tok) and model-b (500 tok) in the same natural minute.
    let l1 = labels(agent_id.clone(), s1.clone(), false);
    tracker.record_records(
        &l1,
        &[
            assistant_record(
                s1.clone(),
                0,
                t0 + 5_000,
                m_a.clone(),
                Some(src.clone()),
                Usage::new(800, 200, 0).with_provider_total_tokens(Some(1_000)),
                None,
            ),
            assistant_record(
                s1,
                1,
                t0 + 15_000,
                m_b.clone(),
                Some(src.clone()),
                Usage::new(400, 100, 0).with_provider_total_tokens(Some(500)),
                None,
            ),
        ],
    );
    // Session 2 sends model-a (2000 tok) in the exact same natural minute.
    let l2 = labels(agent_id, s2.clone(), false);
    tracker.record_records(
        &l2,
        &[assistant_record(
            s2,
            0,
            t0 + 25_000,
            m_a.clone(),
            Some(src),
            Usage::new(1_600, 400, 0).with_provider_total_tokens(Some(2_000)),
            None,
        )],
    );

    tracker.flush(Some(dir.path())).unwrap();
    let mut reloaded = UsageTracker::default();
    assert!(reloaded.load_if_needed(Some(dir.path())).unwrap());

    // Overall: 3 requests in 1 natural minute => active_rpm = 3.0, peak_rpm = 3, peak_tpm = 3500.
    let all = reloaded.query(&UsageQueryRequest::default(), t0 + 30_000, &[]);
    assert_eq!(all.rates.active_rpm, Some(3.0));
    assert_eq!(all.rates.peak_rpm, Some(3));
    assert_eq!(all.rates.peak_tpm, Some(3_500));

    // Model A across both sessions: 2 requests, 3000 tokens in the same minute.
    let only_a = reloaded.query(
        &UsageQueryRequest {
            model: Some(m_a.to_string()),
            ..UsageQueryRequest::default()
        },
        t0 + 30_000,
        &[],
    );
    assert_eq!(only_a.rates.peak_rpm, Some(2));
    assert_eq!(only_a.rates.peak_tpm, Some(3_000));

    // Model B: must NOT inherit Model A's counts from the same session/minute.
    let only_b = reloaded.query(
        &UsageQueryRequest {
            model: Some(m_b.to_string()),
            ..UsageQueryRequest::default()
        },
        t0 + 30_000,
        &[],
    );
    assert_eq!(only_b.rates.peak_rpm, Some(1));
    assert_eq!(only_b.rates.peak_tpm, Some(500));
}

#[test]
fn stale_labels_preserve_rebinding_without_losing_facts_or_relabeling_queries() {
    let mut tracker = UsageTracker::default();
    let sid = SessionId::new().unwrap();
    let mut old = labels(AgentId::new().unwrap(), sid.clone(), false);
    old.metadata_revision = 99;
    let mut current = labels(AgentId::new().unwrap(), sid.clone(), false);
    current.binding_revision = 1;
    current.metadata_revision = 2;
    current.title = Some("new binding".into());
    assert!(tracker.sync_labels_live(&current));
    assert!(!tracker.sync_labels_live(&old));
    let ts = current.last_activity_ms;
    let fact = assistant_record(
        sid.clone(),
        0,
        ts,
        "prov/model".parse().unwrap(),
        None,
        Usage::new(20, 10, 0).with_provider_total_tokens(Some(30)),
        None,
    );
    tracker.record_records_live(&old, vec![super::UsageRecordFact::extract(&fact).unwrap()]);
    tracker.finish_bootstrap();
    let mut stale = current.clone();
    stale.metadata_revision = 1;
    stale.title = None;
    tracker.record_records(&stale, &[input_record(sid.clone(), 1, ts)]);
    let entry = &tracker.sessions[sid.as_str()];
    assert_eq!(entry.agent_id, current.agent_id);
    assert_eq!(entry.title, current.title);
    assert_eq!(entry.ingested_records, 2);
    assert_eq!(entry.messages.user, 1);
    let req = UsageQueryRequest::default();
    let result = tracker.query(&req, ts, &[old.clone(), stale.clone()]);
    assert_eq!(result.tokens.total, Some(30));
    assert_eq!(result.top_sessions[0].title, current.title);
    let mut next = current.clone();
    next.binding_revision += 1;
    next.agent_id = AgentId::new().unwrap();
    let result = tracker.query(&req, ts, &[next.clone(), stale]);
    assert_eq!(result.top_sessions[0].agent_id, next.agent_id);
    assert_eq!(tracker.sessions[sid.as_str()].agent_id, current.agent_id);
    // Deletion can race a delayed label update: even an old stored owner
    // cannot expand the exact set of actually deleted Sessions.
    let deleted = SessionId::new().unwrap();
    tracker.sync_labels(&labels(current.agent_id.clone(), deleted.clone(), false));
    tracker.anonymize_deleted_agent(&[deleted].into());
    tracker.sync_labels(&next);
    assert_eq!(tracker.sessions.len(), 1);
    assert_eq!(tracker.sessions[sid.as_str()].agent_id, next.agent_id);
    assert!(!tracker.sessions[sid.as_str()].deleted);
}

#[test]
fn v9_index_validates_references_and_preserves_rollups_and_cursors() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir_all(dir.path().join("usage")).unwrap();
    let mut entry = entry_from(false);
    entry.ingested_records = 3;
    entry.inherited_history_len = 1;
    entry.turns_total = 1;
    let key = entry.session_id.to_string();
    let hour = bucket_hour_ms(entry.last_activity_ms);
    let payload = serde_json::json!({
        "schema_version": INDEX_SCHEMA_VERSION,
        "sessions": { &key: entry },
        "model_rollups": [[
            &key,
            {
                "bucket_hour_ms": hour,
                "model": "prov/model-a",
                "provider": "prov"
            },
            {
                "requests": 2,
                "total_tokens": 300,
                "has_total": true,
                "minute_buckets": {
                    "0": { "requests": 1, "tokens": 100 },
                    "1": { "requests": 1, "tokens": 200 }
                },
                "last_used_ms": 1_795_860_060_000i64
            }
        ]],
        "tool_rollups": [[
            &key,
            { "bucket_hour_ms": hour, "tool_name": "bash" },
            { "calls": 1, "succeeded": 1 }
        ]]
    });
    let path = dir.path().join("usage/index.json");
    let reject = |bytes: Vec<u8>| {
        fs::write(&path, &bytes).unwrap();
        assert_eq!(
            super::read_index_file(dir.path()).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
        assert_eq!(fs::read(&path).unwrap(), bytes);
    };
    let field = format!("\"{key}\":{}", payload["sessions"][&key]);
    reject(
        payload
            .to_string()
            .replacen(&field, &format!("{field},{field}"), 1)
            .into_bytes(),
    );
    let mut bad = payload.clone();
    bad["sessions"][&key]["session_id"] = serde_json::json!(SessionId::new().unwrap());
    reject(serde_json::to_vec(&bad).unwrap());
    for (field, value) in [
        ("agent_name", serde_json::json!("Former Agent")),
        ("is_delegated", serde_json::json!(false)),
        ("delegated_by", serde_json::Value::Null),
    ] {
        let mut bad = payload.clone();
        bad["sessions"][&key][field] = value;
        reject(serde_json::to_vec(&bad).unwrap());
    }
    for field in [
        "binding_revision",
        "metadata_revision",
        "inherited_history_len",
    ] {
        let mut bad = payload.clone();
        bad["sessions"][&key].as_object_mut().unwrap().remove(field);
        reject(serde_json::to_vec(&bad).unwrap());
    }
    for table in ["model_rollups", "tool_rollups"] {
        let mut bad = payload.clone();
        bad[table][0][0] = serde_json::json!("orphan");
        reject(serde_json::to_vec(&bad).unwrap());
        let mut duplicate = payload.clone();
        duplicate[table]
            .as_array_mut()
            .unwrap()
            .push(payload[table][0].clone());
        reject(serde_json::to_vec(&duplicate).unwrap());
    }
    for flag in ["ephemeral", "deleted"] {
        let mut retained = payload.clone();
        retained["sessions"][&key][flag] = serde_json::json!(true);
        let bytes = serde_json::to_vec(&retained).unwrap();
        fs::write(&path, &bytes).unwrap();
        let sessions = super::read_index_file(dir.path()).unwrap().unwrap();
        assert_eq!(fs::read(&path).unwrap(), bytes);
        let saved = &sessions[&key];
        assert_eq!(saved.model_rollups.len(), 1);
        assert_eq!(saved.tool_rollups.len(), 1);
        assert_eq!(saved.ingested_records, 3);
        assert!(saved.title.is_none() && saved.preview.is_none());
    }
    fs::write(&path, serde_json::to_vec(&payload).unwrap()).unwrap();
    let sessions = super::read_index_file(dir.path()).unwrap().unwrap();
    let index = super::index::UsageIndexFile::from_sessions(sessions.iter());
    super::write_index_file(dir.path(), &index).unwrap();
    let saved: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved, payload);
    let mut reloaded = UsageTracker::default();
    assert!(reloaded.load_if_needed(Some(dir.path())).unwrap());
    let saved = &reloaded.sessions[&key];
    assert_eq!(saved.inherited_history_len, 1);
    assert_eq!(saved.ingested_records, 3);
    assert_eq!(saved.turns_total, 1);
    let res = reloaded.query(&UsageQueryRequest::default(), 1_795_860_120_000, &[]);
    assert_eq!(res.tokens.total, Some(300));
    assert_eq!(res.requests_total, 2);
    assert_eq!(res.rates.active_rpm, Some(1.0));
    assert_eq!(res.rates.peak_tpm, Some(200));
    assert_eq!(res.by_tool[0].calls, 1);
    assert_eq!(res.by_tool[0].ok, 1);
}
