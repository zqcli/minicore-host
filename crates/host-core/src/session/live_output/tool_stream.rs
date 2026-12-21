//! Process-text output leases bound by the Session's accepted assistant history.
use super::*;
use crate::observation::*;
use minicore_host_runtime::tools::ToolInvocation;

struct ToolOutputContext {
    session: Weak<SessionController>,
    source: ToolCallIdentity,
    response_index: u64,
    name: String,
}
impl ToolOutputContext {
    fn admitted(&self, state: &SessionState, live: &Arc<AtomicBool>) -> bool {
        live.load(Ordering::SeqCst)
            && !state.lifecycle.reclaimed
            && state.runner.active.as_ref().is_some_and(|a| {
                a.info.id == self.source.turn.turn_id
                    && Some(&a.info.load_id) == self.source.turn.load_id.as_ref()
            })
            && state
                .live_output
                .turns
                .get(&self.source.turn.turn_id)
                .and_then(|t| t.tools.get(&self.source.tool_call_id))
                .is_some_and(|r| {
                    r.data.state.response_index == self.response_index
                        && r.data.state.name == self.name
                        && r.owned_output
                            .as_ref()
                            .is_some_and(|reg| Arc::ptr_eq(reg, live))
                })
    }
}

#[derive(Clone)]
pub struct ToolOutputLease {
    context: Arc<ToolOutputContext>,
    live: Arc<AtomicBool>,
}
impl ToolOutputLease {
    pub fn source(&self) -> &ToolCallIdentity {
        &self.context.source
    }

    pub fn record_process_exit(
        &self,
        pid: u32,
        exit_code: Option<i32>,
        signal: Option<i32>,
        process_waited: bool,
        cleanup_confirmed: bool,
    ) {
        diagnostics::process_exit(
            self.source(),
            &self.context.name,
            pid,
            exit_code,
            signal,
            process_waited,
            cleanup_confirmed,
        )
        .emit();
    }

    pub fn record_edit(
        &self,
        path: String,
        before: crate::workspace::FileSnapshot,
        after: crate::workspace::FileSnapshot,
        outcome: crate::workspace::EditOutcome,
    ) -> Result<(), Fault> {
        self.context
            .session
            .upgrade()
            .ok_or_else(inactive_output)?
            .record_tool_edit(self, path, before, after, outcome)
    }

    pub fn confirm_cleanup(&self) -> Result<(), Fault> {
        let session = self.context.session.upgrade().ok_or_else(inactive_output)?;
        let mut s = session.lock();
        if !self.admitted(&s) {
            return Err(inactive_output());
        }
        self.live.store(false, Ordering::SeqCst);
        let observers = s
            .runner
            .active
            .as_ref()
            .and_then(|a| a._activation.observers.clone());
        let rev = s.next_runner_rev();
        let visible = SessionController::is_automation_visible_locked(&s);
        let rec = s
            .live_output
            .tool_mut(&self.source().turn.turn_id, &self.source().tool_call_id)
            .unwrap();
        let diagnostic = session.publish_tool_finished(
            visible,
            self.source().clone(),
            rec,
            rev,
            observers.as_deref(),
        );
        let transitioned = diagnostic.is_some();
        drop(s);
        if transitioned {
            session.changed.notify_waiters();
        }
        diagnostic::emit(diagnostic);
        Ok(())
    }

    pub fn mark_non_utf8(&self, channel: &str) -> bool {
        self.with_admitted(channel, |_, _, rec| {
            rec.output.entry(channel.into()).or_default().non_utf8 = true;
            true
        })
    }

    pub(in crate::session) fn admitted(&self, state: &SessionState) -> bool {
        self.context.admitted(state, &self.live)
    }

    pub fn emit(&self, channel: &str, text: &str) -> bool {
        if !self.live.load(Ordering::SeqCst) {
            return false;
        }
        self.with_admitted(channel, |session, visible, rec| {
            session.push_tool_output_locked(
                visible,
                self.source().turn.clone(),
                self.source().tool_call_id.clone(),
                rec,
                channel,
                text,
            )
        })
    }

    fn with_admitted(
        &self,
        channel: &str,
        f: impl FnOnce(&SessionController, bool, &mut ToolRecord) -> bool,
    ) -> bool {
        let Some(session) = self
            .context
            .session
            .upgrade()
            .filter(|_| !channel.is_empty())
        else {
            return false;
        };
        let mut s = session.lock();
        if !self.admitted(&s) {
            return false;
        }
        let visible = SessionController::is_automation_visible_locked(&s);
        let rec = s
            .live_output
            .tool_mut(&self.source().turn.turn_id, &self.source().tool_call_id)
            .unwrap();
        f(&session, visible, rec)
    }
}

impl SessionController {
    pub(crate) fn retain_tool_output_for_invocation(
        self: &Arc<Self>,
        turn_id: &TurnId,
        invocation: &ToolInvocation,
    ) -> Result<ToolOutputLease, Fault> {
        let mut s = self.lock();
        if s.lifecycle.reclaimed {
            return Err(inactive_output());
        }
        let Some(active) = s
            .runner
            .active
            .as_ref()
            .filter(|a| &a.info.id == turn_id && a.is_cancellable())
        else {
            return Err(inactive_output());
        };
        let (call, turn_id_ref) = (
            invocation.tool_call_id.clone(),
            self.turn_identity(&active.info),
        );
        let rec = s
            .live_output
            .turns
            .get(turn_id)
            .and_then(|t| t.tools.get(&call))
            .filter(|r| {
                r.data.result.is_none()
                    && r.data.state.name == invocation.tool_name.as_str()
                    && r.data.arguments.as_ref() == invocation.arguments()
                    && r.owned_output
                        .as_ref()
                        .is_none_or(|l| l.load(Ordering::SeqCst))
            })
            .ok_or_else(inactive_output)?;
        let (response_index, name, newly_owned) = (
            rec.data.state.response_index,
            rec.data.state.name.clone(),
            rec.owned_output.is_none(),
        );
        let live = rec
            .owned_output
            .clone()
            .unwrap_or_else(|| Arc::new(AtomicBool::new(true)));
        if newly_owned
            && !s
                .runner
                .active
                .as_mut()
                .expect("checked Turn")
                .tool_cleanup
                .retain_output(Arc::clone(&live))
        {
            return Err(inactive_output());
        }
        s.live_output.tool_mut(turn_id, &call).unwrap().owned_output = Some(Arc::clone(&live));
        Ok(ToolOutputLease {
            context: Arc::new(ToolOutputContext {
                session: Arc::downgrade(self),
                source: ToolCallIdentity {
                    turn: turn_id_ref,
                    tool_call_id: call,
                },
                response_index,
                name,
            }),
            live,
        })
    }

    pub(in crate::session) fn emit_tool_batch_output(
        &self,
        turn_id: &TurnId,
        call_id: &minicore_host_runtime::ToolCallId,
        channel: &str,
        text: &str,
    ) -> bool {
        if channel.is_empty() {
            return false;
        }
        let mut s = self.lock();
        if s.lifecycle.reclaimed {
            return false;
        }
        let Some(active) = s.runner.active.as_ref().filter(|a| &a.info.id == turn_id) else {
            return false;
        };
        let turn = self.turn_identity(&active.info);
        let visible = Self::is_automation_visible_locked(&s);
        let Some(rec) = s.live_output.tool_mut(turn_id, call_id).filter(|r| {
            r.data.result.is_none()
                && r.owned_output
                    .as_ref()
                    .is_none_or(|l| l.load(Ordering::SeqCst))
        }) else {
            return false;
        };
        self.push_tool_output_locked(visible, turn, call_id.clone(), rec, channel, text)
    }

    pub(in crate::session) fn push_tool_output_locked(
        &self,
        visible: bool,
        turn: TurnIdentity,
        tool_call_id: ToolCallId,
        record: &mut ToolRecord,
        channel: &str,
        text: &str,
    ) -> bool {
        let body = record.output.entry(channel.into()).or_default();
        if body.non_utf8 {
            return false;
        }
        let start = body.text.len() as u64;
        body.text.push_str(text);
        self.pub_act(
            visible,
            ActivityEvent::ToolOutput {
                source: tool_id(turn, tool_call_id),
                data: OutputDelta {
                    channel: channel.into(),
                    start,
                    end: body.text.len() as u64,
                    text: text.into(),
                },
            },
        );
        true
    }
}

fn inactive_output() -> Fault {
    err(
        FaultKind::TurnInternalUnexpected,
        "output lease requires the original active invocation and registered tool cleanup owner",
    )
}
