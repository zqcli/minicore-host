//! Session-local delegation admission and settlement. Registry calls must be
//! made after both the Session lock and connection admission gate are released.
use super::*;
use crate::collaboration::{DelegationContext, DroppedDelegation, QueuedDelegation};
use minicore_host_runtime::model::AssistantPart;

pub(crate) struct SessionSenderFacts {
    pub(crate) role: String,
    pub(crate) delegated_by: Option<SessionRef>,
}

impl SessionController {
    pub(crate) fn sender_facts_owned(&self) -> SessionSenderFacts {
        let s = self.lock();
        let context = s.runner.active.as_ref().and_then(|a| a.delegation.as_ref());
        SessionSenderFacts {
            role: s.info.config.role.name.clone(),
            delegated_by: context.and_then(|d| d.caller.clone()),
        }
    }
    pub(crate) fn active_delegation_context(&self, turn_id: &TurnId) -> Option<DelegationContext> {
        self.lock()
            .runner
            .active
            .as_ref()
            .filter(|a| &a.info.id == turn_id)?
            .delegation
            .clone()
    }
    pub(super) fn projected_delegation(s: &SessionState) -> Option<Box<DelegationAssociation>> {
        let active = s.runner.active.as_ref()?;
        let d = active.delegation.as_ref()?;
        Some(Box::new(DelegationAssociation {
            root: None,
            parent: d.caller.clone()?,
            origin: d.origin.clone()?,
            child: SessionRef {
                agent_id: s.binding.agent_id.clone(),
                session_id: s.info.id.clone(),
            },
            name: d.label.clone(),
            task_message_id: d.task_message_id.clone(),
            outcome: active.info.outcome,
            terminal_turn_id: None,
            terminal: None,
        }))
    }
    pub(crate) fn enqueue_delegation_owned(
        self: &Arc<Self>,
        binding: BindingExpectation,
        message: MessageInput,
        source: MessageSource,
        delegation: QueuedDelegation,
        initial: bool,
    ) -> Result<(MessageAccepted, Timestamp, Record), Fault> {
        self.ensure_executor()?;
        let runtime = UserInput::text(&message.text)
            .map_err(|_| err(FaultKind::SessionInputInvalid, "task must not be empty"))?;
        let mut s = self.lock();
        Self::check_binding(&s, binding)?;
        if !initial {
            Self::check_initial_delivery(&s)?;
        }
        if delegation.turn_override.is_some() && s.info.config.source.is_external() {
            return Err(err(
                FaultKind::SessionConfigInvalid,
                "External Sessions do not support single-Turn model or reasoning overrides",
            ));
        }
        let id = &message.message_id;
        if s.inbox.user.find(id).is_some()
            || s.inbox.agent.find(id).is_some()
            || s.inbox.bound_ids.contains(id)
        {
            return Err(err(
                FaultKind::SessionInputInvalid,
                "duplicate delegation message_id",
            ));
        }
        let mut entry =
            self.prepare_bound_input_locked(&mut s, message, runtime, source, Vec::new())?;
        if initial {
            s.initial_task_id = Some(delegation.context.task_message_id.clone());
        }
        let at = entry.received_at;
        entry.delegation = Some(delegation);
        let (accepted, record) = self.enqueue_input_locked(&mut s, entry);
        Ok((accepted, at, record))
    }

    pub(crate) fn cancel_delegations_owned(
        &self,
        caller: &CallerContext,
        ids: &[MessageId],
    ) -> Result<Vec<MessageId>, Fault> {
        let MessageSource::Agent { source: parent, .. } = caller.source() else {
            return Err(forbidden("delegation control requires a calling Session"));
        };
        let (cancelled, dropped, handle) = self.access.accept_execution(caller, || {
            let mut s = self.lock();
            Self::check_binding(&s, BindingExpectation::Current {})?;
            Self::available(&s)?;
            let entries: Vec<_> = ids
                .iter()
                .filter_map(|id| {
                    input::take_matching_task(&mut s, |ctx| {
                        &ctx.task_message_id == id && ctx.caller.as_ref() == Some(&parent)
                    })
                })
                .collect();
            let mut cleared = input::clear_entries(
                &mut s,
                entries,
                err(
                    FaultKind::SessionInputNotFound,
                    "Caller cancelled queued task",
                ),
            );
            let handle = s.runner.active.as_mut().and_then(|a| {
                let context = a.delegation.as_ref()?;
                let task = context.task_message_id.clone();
                if context.caller.as_ref() != Some(&parent) || !ids.contains(&task) {
                    return None;
                }
                let handle = a.claim_cancel()?;
                cleared.message_ids.push(task);
                Some(handle)
            });
            if handle.is_some() {
                Self::cancel_compaction_locked(&mut s);
            }
            if !cleared.message_ids.is_empty() {
                self.publish(&mut s);
            }
            Ok((cleared.message_ids, cleared.dropped, handle))
        })?;
        if let Some(handle) = handle {
            handle.cancel();
        }
        self.settle_dropped_owned(dropped);
        Ok(cancelled)
    }

    pub(crate) fn touch_memory_owned(&self) {
        if let Ok(host) = self.access.host_owned() {
            host.collaboration.touch_memory_managed(&self.id);
        }
    }
    pub(crate) fn notify_idle_owned(&self) {
        let idle = Self::idle_for_reclaim_locked(&self.lock());
        if idle && let Ok(host) = self.access.host_owned() {
            host.collaboration.on_session_idle(&self.id);
        }
    }
    pub(crate) fn settle_dropped_owned(&self, dropped: Vec<DroppedDelegation>) {
        let n = dropped.len();
        if n > 0 {
            if let Ok(host) = self.access.host_owned() {
                host.collaboration.settle_dropped(dropped);
            }
            self.complete_settlements(n);
        } else {
            self.notify_idle_owned();
        }
    }
    pub(super) fn complete_settlements(&self, count: usize) {
        let mut s = self.lock();
        let prev = s.lifecycle.lifecycle;
        s.pending_settlements -= count;
        Self::finish_memory_close(&mut s);
        self.publish(&mut s);
        let rec = self.closed_record(&s, prev);
        drop(s);
        diagnostic::emit(rec);
        self.notify_idle_owned();
    }

    pub(crate) fn record_delegation_owned(
        &self,
        origin: &ToolCallRef,
        association: &DelegationAssociation,
    ) {
        self.mutate_tool_delegations(origin, |delegations| {
            if let Some(cur) = delegations.iter_mut().find(|d| {
                d.child == association.child && d.task_message_id == association.task_message_id
            }) {
                if cur.terminal_turn_id.is_some()
                    && association.terminal_turn_id.is_some()
                    && cur.terminal_turn_id != association.terminal_turn_id
                {
                    return false;
                }
                let before = cur.clone();
                cur.outcome = cur.outcome.or(association.outcome);
                if cur.terminal_turn_id.is_none() {
                    cur.terminal_turn_id
                        .clone_from(&association.terminal_turn_id);
                }
                if cur.terminal.is_none() {
                    cur.terminal.clone_from(&association.terminal);
                }
                return *cur != before;
            } else {
                delegations.push(association.clone());
            }
            true
        });
    }

    fn mutate_tool_delegations(
        &self,
        origin: &ToolCallRef,
        mut f: impl FnMut(&mut Vec<DelegationAssociation>) -> bool,
    ) {
        let mut s = self.lock();
        if s.lifecycle.reclaimed {
            return;
        }
        let load_id = s
            .runner
            .active
            .as_ref()
            .filter(|a| a.info.id == origin.turn_id)
            .map(|a| a.info.load_id.clone())
            .or_else(|| {
                s.runner
                    .completed
                    .get(&origin.turn_id)
                    .map(|r| r.info.load_id.clone())
            });
        let mut data = if let Some(rec) = s
            .live_output
            .tool_mut(&origin.turn_id, &origin.tool_call_id)
        {
            let live_changed = f(&mut rec.data.state.delegations);
            let record_pos = s.transcript.records.as_deref().and_then(|rows| {
                rows.iter().position(|r| {
                    matches!(
                        &r.entry,
                        HistoryEntry::Runtime {
                            turn_id,
                            item: HistoryItem::ToolResult(res),
                            ..
                        } if turn_id == &origin.turn_id
                            && res.call_id.as_str() == origin.tool_call_id.as_str()
                    )
                })
            });
            let record_changed = record_pos.is_some_and(|pos| {
                let rows = s.transcript.records.as_mut().expect("located row");
                f(&mut Arc::make_mut(rows)[pos].delegations)
            });
            if !live_changed && !record_changed {
                return;
            }
            self.publish(&mut s);
            let rev = s.runner_revision;
            let rec = s
                .live_output
                .tool_mut(&origin.turn_id, &origin.tool_call_id)
                .unwrap();
            rec.data.state.runner_revision = rev;
            rec.data.state.clone()
        } else {
            let Some(rows) = s.transcript.records.as_mut() else {
                return;
            };
            let Some(row) = Arc::make_mut(rows).iter_mut().find(|r| matches!(&r.entry, HistoryEntry::Runtime { turn_id, item: HistoryItem::ToolResult(res), .. } if turn_id == &origin.turn_id && res.call_id.as_str() == origin.tool_call_id.as_str())) else { return; };
            if !f(&mut row.delegations) {
                return;
            }
            self.publish(&mut s);
            let rev = s.runner_revision;
            let Some(tool) = s.transcript.records.as_deref().and_then(|r| {
                live_output::baseline::turn_tool_states(
                    r,
                    &origin.turn_id,
                    rev,
                    Some(&origin.tool_call_id),
                )
                .remove(&origin.tool_call_id)
            }) else {
                return;
            };
            tool
        };
        data.runner_revision = s.runner_revision;
        self.pub_state(
            Self::is_automation_visible_locked(&s),
            crate::StateEvent::Toolcall {
                source: ToolCallIdentity {
                    turn: TurnIdentity {
                        session: self.identity(),
                        turn_id: origin.turn_id.clone(),
                        load_id,
                    },
                    tool_call_id: origin.tool_call_id.clone(),
                },
                data,
            },
        );
    }

    pub(crate) fn deliver_handoff_local(
        self: &Arc<Self>,
        source: MessageSource,
        mut input: MessageInput,
        task_message_id: &MessageId,
        delegations: Vec<DelegationAssociation>,
    ) -> Result<(MessageAccepted, Record), Fault> {
        let runtime = UserInput::text(&input.text).map_err(|_| {
            err(
                FaultKind::SessionInputInvalid,
                "notification must not be empty",
            )
        })?;
        let mut s = self.lock();
        Self::check_initial_delivery(&s)?;
        // Only registered result handoffs can land during the registry probe.
        // Promotion rechecks the inbox before allowing any binding mutation.
        if !matches!(s.rebind_barrier, Some(RebindBarrier::Probing(_))) {
            Self::check_binding(&s, BindingExpectation::Current {})?;
        }
        input.mode = if s.runner.active.is_some() {
            MessageMode::Steer
        } else {
            MessageMode::FollowUp
        };
        input.in_reply_to = Some(task_message_id.clone());
        let entry = self.prepare_bound_input_locked(&mut s, input, runtime, source, delegations)?;
        Ok(self.enqueue_input_locked(&mut s, entry))
    }
}
fn join_texts<'a>(parts: impl IntoIterator<Item = &'a AssistantPart>, sep: &str) -> Option<String> {
    let joined = parts
        .into_iter()
        .filter_map(|p| match p {
            AssistantPart::Text(t) => Some(t.as_ref()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(sep);
    (!joined.trim().is_empty()).then_some(joined)
}

pub(super) fn extract_turn_texts(
    records: &[HistoryRecord],
    turn_id: &TurnId,
) -> (Option<String>, Option<String>) {
    let turn_records = records;
    let resp = turn_records.iter().rev().find_map(|r| match &r.entry {
        HistoryEntry::Runtime {
            turn_id: tid,
            item: HistoryItem::Assistant(a),
            ..
        } if tid == turn_id => join_texts(&a.content, "\n\n"),
        _ => None,
    });
    let part = join_texts(
        turn_records
            .iter()
            .filter_map(|r| match &r.entry {
                HistoryEntry::Partial {
                    turn_id: tid,
                    partial,
                    ..
                } if tid == turn_id => Some(partial.content.iter()),
                _ => None,
            })
            .flatten(),
        "",
    );
    (resp, part)
}
