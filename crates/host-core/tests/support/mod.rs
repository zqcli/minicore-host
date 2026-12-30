#![allow(dead_code)]

pub mod gated_host;
pub use resources::http_server::http;
pub mod input_context;
pub mod local_tools;
pub mod owners;
pub mod persistent;
pub mod provider;
pub mod resources;
pub mod retirement;
pub mod session_update;

use minicore_host_core::{
    CallerContext, HistoryItemData, HistoryRecordData, Host, SessionSnapshot, TurnInfo,
    TurnResultSnapshot,
};
use minicore_host_protocol::*;
use std::time::Duration;

pub async fn pending(host: &Host, caller: &CallerContext, target: &SessionRef) -> SessionSnapshot {
    let mut changes = host
        .session_states(caller, &SessionTarget::from(target))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = host
                .session_state(caller, &SessionTarget::from(target))
                .unwrap();
            if !snapshot.data.pending_interactions.is_empty() {
                return snapshot;
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("actual Runtime approval waiting point")
}

/// Wait until `turn_id` is no longer active and its result snapshot is readable.
pub async fn wait_turn(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    turn_id: &TurnId,
) -> Result<TurnResultSnapshot, Fault> {
    let mut states = host.session_states(caller, &SessionTarget::from(target))?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = states.snapshot()?.data;
            if state.active_turn_id.as_ref() != Some(turn_id)
                && let Ok(snapshot) = host
                    .turn_result_snapshot(caller, &SessionTarget::from(target), turn_id)
                    .await
            {
                return Ok(snapshot);
            }
            states.changed().await?;
        }
    })
    .await
    .expect("Turn did not settle within 10s")
}

/// Read all native history records for `target` across pages.
pub async fn all_history(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
) -> Result<Vec<HistoryRecordData>, Fault> {
    let mut records = Vec::new();
    let mut cursor = None;
    loop {
        let page = host
            .history_read(
                caller,
                &SessionTarget::from(target),
                &HistoryReadRequest {
                    anchor_turn_id: None,
                    cursor,
                    limit: 500,
                    direction: HistoryDirection::Forward,
                },
            )
            .await?
            .data;
        records.extend(page.items);
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    Ok(records)
}

/// Wait until `count` live retained finished turns settle and no turn/save work is active.
pub async fn settled_turn_infos(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    count: usize,
) -> Vec<TurnInfo> {
    settled_turn_infos_within(host, caller, target, count, Duration::from_secs(10)).await
}

/// Wait up to `limit` for `count` live retained finished turns to settle.
pub async fn settled_turn_infos_within(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    count: usize,
    limit: Duration,
) -> Vec<TurnInfo> {
    let mut states = host
        .session_states(caller, &SessionTarget::from(target))
        .unwrap();
    tokio::time::timeout(limit, async {
        loop {
            let history = all_history(host, caller, target).await.unwrap();
            let state = states.snapshot().unwrap().data;
            let finished_ids: Vec<TurnId> = history
                .iter()
                .filter_map(|row| match &row.item {
                    HistoryItemData::TurnFinished { .. } => row.turn_id.clone(),
                    _ => None,
                })
                .collect();
            if finished_ids.len() >= count && state.active_turn_id.is_none() {
                let mut infos = Vec::new();
                let mut active_race = false;
                for turn_id in finished_ids {
                    let Ok(snap) = host
                        .turn_result_snapshot(caller, &SessionTarget::from(target), &turn_id)
                        .await
                    else {
                        // A just-published TurnFinished can precede state.completed insertion if
                        // turn finalization finishes concurrently; retry on the next tick.
                        active_race = true;
                        break;
                    };
                    let Some(state) = snap.info().cloned() else {
                        continue;
                    };
                    let load_id = snap.load_id().cloned().expect("live Turn LoadId");
                    let config = snap.config().cloned().expect("live Turn config");
                    infos.push(TurnInfo {
                        id: snap.turn_id,
                        session_id: snap.session.session_id,
                        load_id,
                        state: state.state,
                        config_revision: state.config_revision,
                        config,
                        outcome: state.outcome,
                        requests: state.requests,
                        tool_rounds: state.tool_rounds,
                        phase: state.phase,
                        model_retry: state.model_retry,
                        model_attempts: state.model_attempts,
                        fault: state.fault,
                        cleanup_faults: state.cleanup_faults,
                        context_used_tokens: state.context_used_tokens,
                        context_window_tokens: state.context_window_tokens,
                    });
                }
                if !active_race && infos.len() >= count {
                    return infos;
                }
                if active_race {
                    tokio::task::yield_now().await;
                    continue;
                }
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .expect("actual Turn completion")
}
