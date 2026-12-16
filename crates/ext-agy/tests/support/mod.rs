use super::*;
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
                target,
                &HistoryReadRequest {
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
    let mut states = host.session_states(caller, target).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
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
                    let Ok(snap) = host.turn_result_snapshot(caller, target, &turn_id).await else {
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
