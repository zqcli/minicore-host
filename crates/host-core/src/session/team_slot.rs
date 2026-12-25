//! Single-track delegation & team slot attached to `SessionController`.
use super::*;
use crate::collaboration::{
    ChildDelegationSpec, ChildSettleHook, ChildSettlement, DelegationAssociation, RootCloseHook,
    SessionIdleHook,
};
use minicore_host_runtime::model::AssistantPart;

pub(crate) struct SessionSenderFacts {
    pub(crate) role: String,
    pub(crate) member: Option<String>,
    pub(crate) delegated_by: Option<SessionRef>,
    pub(crate) delegation_root: Option<SessionRef>,
    pub(crate) is_root_scope: bool,
}

pub(in crate::session) struct ActiveChildHook {
    pub(in crate::session) spec: ChildDelegationSpec,
    pub(in crate::session) on_settled: ChildSettleHook,
    pub(in crate::session) last_outcome: Option<TurnOutcome>,
    pub(in crate::session) terminal_turn_id: Option<TurnId>,
    pub(in crate::session) last_response_text: Option<String>,
    pub(in crate::session) last_partial_text: Option<String>,
    pub(in crate::session) last_fault: Option<Fault>,
}

#[derive(Default)]
pub(in crate::session) struct TeamSlot {
    pub(in crate::session) member_name: Option<String>,
    pub(in crate::session) is_root_scope: bool,
    pub(in crate::session) root_sealed: bool,
    pub(in crate::session) root_seal_token: Option<Arc<CancellationToken>>,
    pub(in crate::session) root_close_hook: Option<RootCloseHook>,
    pub(in crate::session) idle_hook: Option<SessionIdleHook>,
    pub(in crate::session) active_child: Option<ActiveChildHook>,
    pub(in crate::session) retained_spec: Option<(ChildDelegationSpec, Option<TurnOutcome>)>,
    pub(in crate::session) handoff_pending: bool,
}

impl TeamSlot {
    fn ensure_active_delegation(&self, spec: &ChildDelegationSpec) -> Result<(), Fault> {
        if self.active_child.as_ref().map(|hook| &hook.spec) != Some(spec) {
            return Err(err(
                FaultKind::SessionOwnershipMismatch,
                "delegation is no longer active",
            ));
        }
        Ok(())
    }

    pub(in crate::session) fn seal_root(&mut self) {
        if self.is_root_scope {
            self.root_sealed = true;
            if let Some(token) = &self.root_seal_token {
                token.cancel();
            }
        }
    }

    pub(in crate::session) fn projected_delegation(&self) -> Option<Box<DelegationAssociation>> {
        let (spec, outcome) = self
            .active_child
            .as_ref()
            .map(|h| (&h.spec, h.last_outcome))
            .or_else(|| {
                self.handoff_pending
                    .then_some(())
                    .and(self.retained_spec.as_ref())
                    .map(|(s, o)| (s, *o))
            })?;
        Some(Box::new(DelegationAssociation {
            root: Some(spec.root.clone()),
            parent: spec.parent.clone(),
            origin: spec.origin.clone(),
            child: spec.child.clone(),
            name: Some(spec.member.clone()),
            task_message_id: spec.task_message_id.clone(),
            outcome,
            terminal_turn_id: None,
        }))
    }

    pub(in crate::session) fn record_turn_result(
        &mut self,
        result: &TurnResult,
        records: &[HistoryRecord],
    ) {
        if let Some(h) = &mut self.active_child {
            (h.last_response_text, h.last_partial_text) =
                extract_turn_texts(records, &result.info.id);
            h.last_outcome = result.info.outcome;
            h.terminal_turn_id = Some(result.info.id.clone());
            h.last_fault = result.info.fault.clone();
        }
        if let Some((_, outcome)) = &mut self.retained_spec {
            *outcome = result.info.outcome;
        }
    }
}

impl SessionController {
    #[cfg(test)]
    pub(crate) fn bind_root_scope_owned(&self, on_root_close: RootCloseHook) -> Result<(), Fault> {
        self.bind_root_scope_with_seal_owned(None, on_root_close)
    }

    pub(crate) fn bind_root_scope_with_seal_owned(
        &self,
        seal_token: Option<Arc<CancellationToken>>,
        on_root_close: RootCloseHook,
    ) -> Result<(), Fault> {
        let delegated = self.is_delegated_owned();
        let mut s = self.lock();
        Self::check_binding(&s, BindingExpectation::Current {})?;
        Self::check_team_admission(&s)?;
        Self::open(&s)?;
        if s.lifecycle.deleting || s.team.root_sealed {
            return Err(err(
                FaultKind::SessionLifecycleClosing,
                "delegation root scope is sealed",
            ));
        }
        if delegated || s.team.active_child.is_some() {
            return Err(err(
                FaultKind::SessionOwnershipMismatch,
                "delegated child Session cannot own a root scope",
            ));
        }
        if !s.team.is_root_scope {
            s.team.is_root_scope = true;
            s.team.root_seal_token = seal_token;
            s.team.root_close_hook = Some(on_root_close);
        }
        Ok(())
    }

    pub(crate) fn ensure_root_scope_open_local(&self) -> Result<(), Fault> {
        let s = self.lock();
        Self::open(&s)?;
        if s.lifecycle.deleting
            || s.team.root_sealed
            || s.team
                .root_seal_token
                .as_ref()
                .is_some_and(|t| t.is_cancelled())
        {
            return Err(err(
                FaultKind::SessionLifecycleClosing,
                "delegation root scope is sealed",
            ));
        }
        Ok(())
    }

    pub(crate) fn detach_root_scope(&self, token: &Arc<CancellationToken>) {
        let mut s = self.lock();
        if s.team
            .root_seal_token
            .as_ref()
            .is_some_and(|t| Arc::ptr_eq(t, token))
        {
            s.team.is_root_scope = false;
            s.team.root_seal_token = None;
            s.team.root_close_hook = None;
            self.publish(&mut s);
        }
    }

    pub(crate) fn sender_facts_owned(&self) -> SessionSenderFacts {
        let (delegated_by, delegation_root) = self
            .access
            .host_owned()
            .ok()
            .and_then(|host| host.team_manager())
            .and_then(|team| team.live_lineage(&self.id))
            .unzip();
        let s = self.lock();
        SessionSenderFacts {
            role: s.info.config.role.name.clone(),
            member: s.team.member_name.clone(),
            delegation_root,
            delegated_by,
            is_root_scope: s.team.is_root_scope,
        }
    }

    pub(crate) fn dispatch_delegated_local(
        self: &Arc<Self>,
        spec: &ChildDelegationSpec,
        source: MessageSource,
        input: MessageInput,
        on_settled: ChildSettleHook,
    ) -> Result<(MessageAccepted, Record), Fault> {
        self.ensure_executor()?;
        let runtime = UserInput::text(&input.text)
            .map_err(|_| err(FaultKind::SessionInputInvalid, "input must not be empty"))?;
        let mut s = self.lock();
        Self::open(&s)?;
        Self::check_team_admission(&s)?;
        if s.team.is_root_scope || s.team.active_child.is_some() {
            let kind = if s.team.is_root_scope {
                FaultKind::SessionOwnershipMismatch
            } else {
                FaultKind::SessionBusy
            };
            return Err(err(
                kind,
                "target Session cannot accept delegated dispatch in current state",
            ));
        }
        let is_first = s.team.retained_spec.is_none();
        if !s.info.origin.is_agent()
            || s.binding.agent_id != spec.child.agent_id
            || s.team
                .retained_spec
                .as_ref()
                .is_some_and(|(old, _)| old.parent != spec.parent || old.root != spec.root)
        {
            return Err(err(
                FaultKind::SessionOwnershipMismatch,
                "delegation relationship does not match target Session owner",
            ));
        }
        // Complete fallible admission before binding the child, then publish both together.
        let mut entry = self.prepare_input_locked(&mut s, input, runtime, source, Vec::new())?;
        if let MessageSource::Agent {
            relation,
            message_kind,
            ..
        } = &mut entry.source
        {
            relation.get_or_insert(AgentMessageRelation::Parent);
            *message_kind = Some(if is_first {
                AgentMessageKind::Task
            } else {
                AgentMessageKind::Message
            });
        }
        if is_first {
            s.info
                .delegated_by
                .get_or_insert_with(|| spec.parent.clone());
            s.info
                .delegation_root
                .get_or_insert_with(|| spec.root.clone());
            s.team.member_name = Some(spec.member.clone());
            s.info.title.get_or_insert_with(|| spec.member.clone());
        }
        s.team.active_child = Some(ActiveChildHook {
            spec: spec.clone(),
            on_settled,
            last_outcome: None,
            terminal_turn_id: None,
            last_response_text: None,
            last_partial_text: None,
            last_fault: None,
        });
        s.team.retained_spec = Some((spec.clone(), None));
        let accepted = self.enqueue_input_locked(&mut s, entry);
        let labels = Self::labels_from_state(&s);
        drop(s);
        self.push_usage_labels(labels);
        Ok(accepted)
    }

    pub(crate) fn ensure_active_delegation_local(
        &self,
        spec: &ChildDelegationSpec,
    ) -> Result<(), Fault> {
        self.lock().team.ensure_active_delegation(spec)
    }

    pub(crate) fn accept_delegated_reply_local(
        self: &Arc<Self>,
        spec: &ChildDelegationSpec,
        to_child: bool,
        source: MessageSource,
        input: MessageInput,
    ) -> Result<(MessageAccepted, Record), Fault> {
        self.ensure_executor()?;
        let runtime = UserInput::text(&input.text)
            .map_err(|_| err(FaultKind::SessionInputInvalid, "input must not be empty"))?;
        let mut state = self.lock();
        Self::check_team_admission(&state)?;
        if to_child {
            // Registry entries may be provisional or already settling. Check the
            // committed slot under the same lock as the actual inbox mutation.
            state.team.ensure_active_delegation(spec)?;
        } else if spec.parent != spec.root && state.team.active_child.is_none() {
            self.access.ensure_business_owned()?;
        }
        let accepted = self.accept_message_locked(&mut state, input, runtime, source)?;
        let labels = Self::labels_from_state(&state);
        drop(state);
        self.push_usage_labels(labels);
        Ok(accepted)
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
                if cur == association {
                    return false;
                }
                *cur = association.clone();
            } else {
                delegations.push(association.clone());
            }
            true
        });
    }

    pub(crate) fn update_delegation_outcome_owned(
        &self,
        origin: &ToolCallRef,
        outcome: Option<TurnOutcome>,
        terminal_turn_id: Option<TurnId>,
    ) {
        self.mutate_tool_delegations(origin, |delegations| {
            delegations
                .iter_mut()
                .filter(|d| {
                    d.origin == *origin
                        && (d.outcome != outcome || d.terminal_turn_id != terminal_turn_id)
                })
                .fold(false, |_, d| {
                    d.outcome = outcome;
                    d.terminal_turn_id.clone_from(&terminal_turn_id);
                    true
                })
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
            if !f(&mut rec.data.state.delegations) {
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
        input.mode = if s.runner.active.is_some() {
            MessageMode::Steer
        } else {
            MessageMode::FollowUp
        };
        input.in_reply_to = Some(task_message_id.clone());
        let entry = self.prepare_input_locked(&mut s, input, runtime, source, delegations)?;
        Ok(self.enqueue_input_locked(&mut s, entry))
    }

    pub(crate) fn bind_idle_hook_owned(&self, hook: SessionIdleHook) {
        self.lock().team.idle_hook = Some(hook);
    }

    pub(crate) fn handoff_delegation_owned(&self) {
        loop {
            let (child_hook, root_close, closed) = {
                let mut s = self.lock();
                if s.runner.active.is_some() || s.runner.preparing || s.team.handoff_pending {
                    return;
                }
                let closed = s.lifecycle.lifecycle != SessionLifecycle::Open;
                let root_close = closed.then(|| s.team.root_close_hook.take()).flatten();
                let child_hook = (closed || !s.inbox.has_any_input())
                    .then(|| s.team.active_child.take())
                    .flatten();
                if child_hook.is_none() && root_close.is_none() {
                    let idle_hook = Self::idle_for_reclaim_locked(&s)
                        .then(|| s.team.idle_hook.clone())
                        .flatten();
                    drop(s);
                    if let Some(hook) = idle_hook {
                        hook();
                    }
                    return;
                }
                if child_hook.is_some() {
                    s.team.handoff_pending = true;
                }
                if child_hook.is_some() || root_close.is_some() {
                    self.publish(&mut s);
                }
                (child_hook, root_close, closed)
            };
            if let Some(h) = child_hook {
                let task_id = h.spec.task_message_id.clone();
                let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    (h.on_settled)(ChildSettlement {
                        outcome: h.last_outcome,
                        terminal_turn_id: h.terminal_turn_id,
                        response_text: h.last_response_text,
                        partial_text: h.last_partial_text,
                        fault: h.last_fault,
                        closed,
                    })
                }));
                let mut s = self.lock();
                let prev = s.lifecycle.lifecycle;
                s.team.handoff_pending = false;
                if s.team
                    .retained_spec
                    .as_ref()
                    .is_some_and(|(spec, _)| spec.task_message_id == task_id)
                {
                    s.team.retained_spec = None;
                }
                Self::finish_memory_close(&mut s);
                self.publish(&mut s);
                let closed_rec = self.closed_record(&s, prev);
                drop(s);
                diagnostic::emit(closed_rec);
            }
            if let Some(on_root_close) = root_close {
                let _ = std::panic::catch_unwind(AssertUnwindSafe(|| on_root_close()));
            }
        }
    }

    pub(crate) fn is_delegated_owned(&self) -> bool {
        self.access
            .host_owned()
            .ok()
            .and_then(|h| h.team_manager())
            .is_some_and(|team| team.is_live_delegated_child(&self.id))
    }
    pub(super) fn live_parent(&self) -> Option<SessionRef> {
        self.access
            .host_owned()
            .ok()?
            .team_manager()?
            .live_parent(&self.id)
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

fn extract_turn_texts(
    records: &[HistoryRecord],
    turn_id: &TurnId,
) -> (Option<String>, Option<String>) {
    let start = records
        .iter()
        .rposition(|r| r.entry.turn_id().is_some_and(|tid| tid != turn_id))
        .map_or(0, |i| i + 1);
    let turn_records = &records[start..];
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
