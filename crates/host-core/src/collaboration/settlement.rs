use super::{
    CollaborationRegistry, DroppedDelegation, ExecutedSettlement, MAX_RESULT_PREVIEW_CHARS,
    diagnostics,
    types::{id_fault, unavailable},
};
use minicore_host_protocol::{
    DelegationDeliveryStatus as Delivery, DelegationExecutionStatus as Execution, *,
};
use std::sync::Arc;

struct Settlement {
    id: MessageId,
    target: SessionRef,
    accepted_at: Option<Timestamp>,
    execution: Execution,
    response: Option<String>,
    partial: Option<String>,
    fault: Option<Fault>,
    cleanup_faults: Vec<Fault>,
    closed: bool,
}

impl CollaborationRegistry {
    pub fn settle_executed(self: &Arc<Self>, payload: ExecutedSettlement) {
        let turn_id = payload.turn_id;
        self.settle(Settlement {
            id: payload.task_message_id,
            target: payload.target,
            accepted_at: None,
            execution: match payload.outcome {
                TurnOutcome::Completed => Execution::Completed { turn_id },
                TurnOutcome::Cancelled => Execution::Cancelled { turn_id },
                TurnOutcome::Failed => Execution::Failed { turn_id },
            },
            response: payload.response_text,
            partial: payload.partial_text,
            fault: payload.fault,
            cleanup_faults: payload.cleanup_faults,
            closed: payload.closed,
        });
    }

    pub fn settle_dropped(self: &Arc<Self>, dropped: Vec<DroppedDelegation>) {
        for item in dropped {
            self.settle(Settlement {
                id: item.task_message_id,
                target: item.target,
                accepted_at: Some(item.accepted_at),
                execution: Execution::NotExecuted {},
                response: None,
                partial: None,
                fault: Some(item.fault),
                cleanup_faults: Vec::new(),
                closed: item.closed,
            });
        }
    }

    fn settle(self: &Arc<Self>, result: Settlement) {
        // ID generation can consult the OS. Never run it under the leaf lock.
        let fault = result.fault.map(Fault::ensure_diagnostic_id);
        let preview = result
            .response
            .as_deref()
            .or(result.partial.as_deref())
            .map(|text| text.chars().take(MAX_RESULT_PREVIEW_CHARS).collect());
        let (snapshot, depth) = {
            let mut state = self.lock();
            let Some(index) = state
                .tasks
                .iter()
                .position(|t| t.context.task_message_id == result.id)
            else {
                return;
            };
            let task = &mut state.tasks[index];
            if !task.active()
                || task
                    .target
                    .as_ref()
                    .is_some_and(|id| *id != result.target.session_id)
            {
                return;
            }
            // An executing Turn supplied its true acceptance time on claim;
            // a dropped message can be our first evidence of acceptance.
            let snap = match result.accepted_at {
                Some(time) => task.accepted(self, &result.target, time),
                None => match task.snapshot.as_deref_mut() {
                    Some(snap) => snap,
                    None => return,
                },
            };
            if snap.target != result.target
                || snap
                    .execution
                    .turn_id()
                    .is_some_and(|turn| Some(turn) != result.execution.turn_id())
            {
                return;
            }
            if snap.caller.is_some() {
                self.start_work();
                snap.delivery = Delivery::Pending {};
            } else {
                self.bump_handoff_epoch();
            }
            snap.execution = result.execution;
            snap.fault = fault;
            snap.cleanup_faults = result.cleanup_faults;
            snap.result_preview = preview;
            snap.settled_at = Some(Timestamp::now());
            snap.revision += 1;
            let snapshot = snap.clone();
            let depth = task.context.depth;
            state.pending_publishes.push_back(snapshot.clone());
            let task = state.tasks.remove(index);
            state.tasks.push(task);
            if snapshot.delivery.is_settled() {
                state.prune_settled();
            }
            (snapshot, depth)
        };
        if result.closed {
            self.remove_session_state(&result.target.session_id);
        }
        self.drain_publishes();
        if snapshot.delivery.is_settled() {
            diagnostics::delegation_settled(&snapshot, depth, false, None);
        } else {
            // Generate once, outside the leaf lock. An ID failure is a delivery
            // failure, never permission to repeat the accepted task.
            let message_id = MessageId::new().map_err(id_fault);
            let delivery = message_id.and_then(|message_id| {
                let input = MessageInput {
                    message_id,
                    mode: MessageMode::FollowUp,
                    in_reply_to: Some(result.id.clone()),
                    text: format_delegation_result(
                        snapshot.label.as_deref(),
                        &snapshot.target,
                        snapshot.execution.outcome(),
                        snapshot.fault.as_ref(),
                        result.response.as_deref(),
                        result.partial.as_deref(),
                    ),
                };
                self.handle
                    .get()
                    .ok_or_else(unavailable)?
                    .deliver_handoff(&snapshot, input)
            });
            let delivery = match delivery {
                Ok(accepted) => Delivery::Accepted {
                    message_id: accepted.message_id,
                },
                Err(fault) => {
                    let fault = fault.ensure_diagnostic_id();
                    diagnostics::handoff_failed(&snapshot, &fault);
                    Delivery::Failed { fault }
                }
            };
            let (delivered, delivery_fault) = match &delivery {
                Delivery::Accepted { .. } => (true, None),
                Delivery::Failed { fault } => (false, Some(fault.clone())),
                _ => (false, None),
            };
            let updated = {
                let mut state = self.lock();
                let snap = state
                    .tasks
                    .iter_mut()
                    .find(|t| t.context.task_message_id == result.id)
                    .and_then(|task| task.snapshot.as_deref_mut())
                    .expect("pending handoff pins its task");
                snap.delivery = delivery;
                snap.revision += 1;
                let updated = snap.clone();
                state.pending_publishes.push_back(updated.clone());
                state.prune_settled();
                drop(state);
                self.finish_work();
                updated
            };
            diagnostics::delegation_settled(&updated, depth, delivered, delivery_fault.as_ref());
            self.drain_publishes();
        }
        self.schedule_eviction();
    }
}

pub(super) fn escape(text: &str, out: &mut String) {
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\n' | '\r' | '\t' => out.push(ch),
            c if c.is_control() || matches!(c, '\u{fffe}' | '\u{ffff}') => out.push('\u{fffd}'),
            c => out.push(c),
        }
    }
}

pub fn format_delegation_result(
    label: Option<&str>,
    target: &SessionRef,
    outcome: Option<TurnOutcome>,
    fault: Option<&Fault>,
    response_text: Option<&str>,
    partial_text: Option<&str>,
) -> String {
    let mut out = String::from("<delegation-result ");
    out.push_str(match outcome {
        Some(TurnOutcome::Completed) => "outcome=\"completed\"",
        Some(TurnOutcome::Cancelled) => "outcome=\"cancelled\"",
        Some(TurnOutcome::Failed) => "outcome=\"failed\"",
        None => "status=\"not_executed\"",
    });
    if let Some(label) = label.filter(|l| !l.trim().is_empty()) {
        out.push_str(" label=\"");
        escape(label, &mut out);
        out.push('"');
    }
    out.push_str(" session_id=\"");
    out.push_str(target.session_id.as_str());
    out.push_str("\">");
    if let Some(fault) = fault {
        out.push_str("\nfault: ");
        out.push_str(
            &fault
                .message()
                .replace("</delegation-result>", "&lt;/delegation-result&gt;"),
        );
    }
    if let Some(body) = response_text.or(partial_text) {
        out.push('\n');
        out.push_str(&body.replace("</delegation-result>", "&lt;/delegation-result&gt;"));
        if response_text.is_none() {
            out.push_str("\n\n(partial response)");
        }
    }
    out.push_str("\n</delegation-result>");
    out
}
