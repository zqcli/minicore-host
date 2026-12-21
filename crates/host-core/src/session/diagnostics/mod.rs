//! Scalar extraction for real Session and Turn fact boundaries.
mod compaction;
mod runtime;
use super::*;
use crate::diagnostics::{event, turn_context};
pub(super) use compaction::{
    CompactionEvent, compaction, compaction_context, compaction_utilities,
};
use minicore_host_runtime::diagnostics::{Context, EventData, LogValue, Scope};
use minicore_host_runtime::model::Usage;
pub(super) use runtime::{
    cleanup_failed, interaction_requested, interaction_resolved, model_reported, model_retry,
    preparation_failed, process_exit, session_branch_selected, session_updated, tool_finished,
    tool_started, web_search_finished,
};
use tracing::Level;

macro_rules! attrs { ($($a:ident)*) => { &[$(stringify!($a)),*] }; }
pub(super) use attrs;
macro_rules! set { ($d:expr; $($k:ident : $v:expr),* $(,)?) => {{ let mut d = $d; $(d = d.attribute(stringify!($k), $v);)* d }}; }
pub(super) use set;
macro_rules! rec {
    ($lvl:expr, $sc:expr, $co:expr, $ev:expr, $msg:expr, $ctx:expr $(, fault: $f:expr)? ; $($k:ident : $v:expr),* $(; opt $($ok:ident : $ov:expr),* $(,)?)? $(,)?) => {{
        let spec = event($lvl, $sc, $co, $ev, $msg, attrs!($($k)* $($($ok)*)?));
        #[allow(unused_mut)]
        let mut data = set!(EventData::default().context($ctx); $($k: $v),*);
        $(data = data.fault($f);)?
        $($(data = attr_if(data, stringify!($ok), $ov);)*)?
        Record::new(spec, data)
    }};
}
pub(super) use rec;

const TURN_ATTRS: &[&str] = attrs!(phase outcome controller_revision runner_revision duration_ms requests tool_rounds upstream_status upstream_request_id provider_type provider_code retry_after_ms);

pub(super) fn attr_if<T: Into<LogValue>>(d: EventData, k: &'static str, v: Option<T>) -> EventData {
    match v {
        Some(val) => d.attribute(k, val),
        None => d,
    }
}
pub(super) fn reasoning_name(p: ReasoningPreference) -> &'static str {
    use ReasoningPreference as R;
    match p {
        R::Auto => "auto",
        R::Disabled => "disabled",
        R::Low => "low",
        R::Medium => "medium",
        R::High => "high",
        R::XHigh => "xhigh",
        R::Max => "max",
        R::Ultra => "ultra",
    }
}
pub(super) fn attach_usage_attrs(d: EventData, u: Option<Usage>) -> EventData {
    let Some(u) = u else {
        return d;
    };
    [
        ("input_tokens", u.input_tokens()),
        ("output_tokens", u.output_tokens()),
        ("reasoning_tokens", u.reasoning_tokens()),
        ("cache_read_tokens", u.cache_read_tokens()),
        ("cache_write_tokens", u.cache_write_tokens()),
        ("provider_total_tokens", u.provider_total_tokens()),
    ]
    .into_iter()
    .fold(d, |a, (k, v)| attr_if(a, k, v))
}
pub(super) fn attach_fault_metadata(d: EventData, f: &Fault) -> EventData {
    let d = attr_if(d.fault(f), "retry_after_ms", f.retry_after_ms());
    match f.details() {
        Some(FaultDetails::Upstream(u)) => attr_if(
            [
                ("upstream_request_id", u.request_id.as_deref()),
                ("provider_type", u.provider_type.as_deref()),
                ("provider_code", u.provider_code.as_deref()),
            ]
            .into_iter()
            .fold(d, |a, (k, v)| attr_if(a, k, v)),
            "upstream_status",
            u.http_status.map(u64::from),
        ),
        _ => d,
    }
}
pub(super) fn input(
    ctx: Context,
    r: &QueuedInput,
    rev: u64,
    ns: usize,
    nt: usize,
    bound: bool,
) -> Record {
    let (ev, msg) = if bound {
        ("session.input_bound", "Input bound to its actual Turn")
    } else {
        (
            "session.input_accepted",
            "Input accepted into the actual Session queue",
        )
    };
    let (oa, os) = match &r.source {
        MessageSource::Agent { source, .. } => (
            Some(source.agent_id.as_str()),
            Some(source.session_id.as_str()),
        ),
        MessageSource::User {} | MessageSource::Automation { .. } => (None, None),
    };
    let c = Context {
        message_id: Some(r.message.message_id.clone()),
        in_reply_to: r.message.in_reply_to.clone(),
        ..ctx
    };
    rec!(Level::INFO, Scope::Session, "session.controller", ev, msg, c; queue: if r.queue == InputQueue::NextStep { "next-step" } else { "next-turn" }, order: r.order, mode: if r.message.mode == MessageMode::FollowUp { "follow_up" } else { "steer" }, controller_revision: rev, next_step_len: ns as u64, next_turn_len: nt as u64; opt origin_agent_id: oa, origin_session_id: os)
}
pub(super) fn turn_started(src: &TurnIdentity, info: &TurnInfo, rev: u64) -> Record {
    rec!(Level::INFO, Scope::Turn, "turn.owner", "turn.started", "Turn bound to its selected execution resources", turn_context(src); phase: "starting", model: info.config.model.as_str(), reasoning: reasoning_name(info.config.reasoning), tools_count: info.config.tools.len() as u64, controller_revision: rev, config_revision: info.config_revision)
}
pub(crate) fn history_failed(ctx: Context, fault: &Fault, phase: &'static str, rev: u64) -> Record {
    let ev = if fault.kind() == Some(FaultKind::SessionHistoryLoadFailed) {
        "session.history_read_failed"
    } else {
        "session.history_write_failed"
    };
    rec!(Level::ERROR, Scope::Session, "session.history", ev, "Session history operation failed; original business fault is retained", ctx, fault: fault; phase: phase, controller_revision: rev)
}
pub(super) fn turn_data(src: &TurnIdentity, info: &TurnInfo) -> EventData {
    let d = attr_if(
        set!(EventData::default().context(turn_context(src)); requests: info.requests, tool_rounds: info.tool_rounds),
        "outcome",
        info.outcome.map(|o| match o {
            TurnOutcome::Completed => "completed",
            TurnOutcome::Cancelled => "cancelled",
            TurnOutcome::Failed => "failed",
        }),
    );
    match &info.fault {
        Some(f) => attach_fault_metadata(d, f),
        None => d,
    }
}
fn turn_ev(lvl: Level, ev: &'static str, msg: &'static str, data: EventData) -> Record {
    Record::new(
        event(lvl, Scope::Turn, "turn.owner", ev, msg, TURN_ATTRS),
        data,
    )
}
pub(super) fn turn_finished(src: &TurnIdentity, info: &TurnInfo, start: Instant) -> Record {
    turn_ev(
        Level::INFO,
        "turn.finished",
        "Turn finished after its original save and cleanup barriers",
        attr_if(
            turn_data(src, info).attribute("phase", "finished"),
            "duration_ms",
            u64::try_from(start.elapsed().as_millis()).ok(),
        ),
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::session) struct Schedule {
    paused: bool,
    parent_paused: bool,
    unloaded_with_input: bool,
    residency: Residency,
    blocked: bool,
}
impl Schedule {
    pub(in crate::session) fn capture(s: &SessionState) -> Self {
        Self {
            paused: s.lifecycle.paused,
            parent_paused: s.lifecycle.parent_paused,
            unloaded_with_input: s.lifecycle.unloaded_with_input,
            residency: s.lifecycle.residency,
            blocked: s.lifecycle.block_reason.is_some(),
        }
    }
}

impl SessionController {
    fn sched_ctx(&self, s: &SessionState, op: Option<&OperationId>) -> Context {
        Context {
            operation_id: op.cloned(),
            load_id: s.lifecycle.load_id.clone(),
            turn_id: s.runner.active.as_ref().map(|a| a.info.id.clone()),
            ..diagnostic::session_context(&self.identity())
        }
    }
    pub(super) fn terminal_claim_record(&self, s: &SessionState, newly: bool) -> Option<Record> {
        let a = s.runner.active.as_ref().filter(|a| {
            newly && a.info.outcome == Some(TurnOutcome::Failed) && a.info.fault.is_some()
        })?;
        Some(turn_ev(
            Level::ERROR,
            "turn.failed",
            "Turn owner claimed its primary execution failure",
            set!(turn_data(&self.turn_identity(&a.info), &a.info); phase: "finalizing", controller_revision: s.controller_revision, runner_revision: s.runner_revision),
        ))
    }
    pub(super) fn cancel_claim_record(
        &self,
        s: &SessionState,
        claimed: bool,
        reason: &'static str,
        op: Option<OperationId>,
        pub_rev: bool,
    ) -> Option<Record> {
        let a = s.runner.active.as_ref().filter(|_| claimed)?;
        let ctx = Context {
            operation_id: op,
            ..turn_context(&self.turn_identity(&a.info))
        };
        let (cr, rr) = if pub_rev {
            (Some(s.controller_revision), Some(s.runner_revision))
        } else {
            (None, None)
        };
        Some(
            rec!(Level::INFO, Scope::Turn, "turn.owner", "turn.cancel_claimed", "Turn owner claimed cancellation", ctx; phase: "cancelling", reason: reason; opt controller_revision: cr, runner_revision: rr),
        )
    }
    pub(super) fn closed_record(&self, s: &SessionState, prev: SessionLifecycle) -> Option<Record> {
        (s.live_output.published && prev != SessionLifecycle::Closed && s.lifecycle.lifecycle == SessionLifecycle::Closed)
            .then(|| rec!(Level::INFO, Scope::Session, "session.controller", "session.closed", "Session completed its actual close barriers", diagnostic::session_context(&self.identity()); mode: if s.info.mode == StorageMode::Memory { "memory" } else { "persistent" }, controller_revision: s.controller_revision))
    }
    pub(super) fn close_records(
        &self,
        s: &SessionState,
        prev: SessionLifecycle,
        was_cancellable: bool,
        reason: &'static str,
        op: Option<OperationId>,
    ) -> Vec<Record> {
        let mut records = Vec::new();
        if prev == SessionLifecycle::Open && s.lifecycle.lifecycle != SessionLifecycle::Open {
            records.push(rec!(Level::INFO, Scope::Session, "session.controller", "session.close_accepted", "Session owner accepted close intent", Context { operation_id: op.clone(), ..diagnostic::session_context(&self.identity()) }; reason: reason, controller_revision: s.controller_revision));
        }
        let claimed = was_cancellable
            && s.runner
                .active
                .as_ref()
                .is_some_and(|a| a.info.state == TurnState::Cancelling);
        records.extend(self.cancel_claim_record(s, claimed, reason, op, true));
        records.extend(self.closed_record(s, prev));
        records
    }
    pub(in crate::session) fn resource_refused(&self, s: &SessionState, fault: &Fault) -> Record {
        let lvl = if matches!(
            fault.kind(),
            Some(
                FaultKind::SessionResourceMissing
                    | FaultKind::SessionConfigInvalid
                    | FaultKind::SessionConfigConflict
                    | FaultKind::SessionLifecycleClosing
                    | FaultKind::HostLifecycleUnavailable
            )
        ) {
            Level::WARN
        } else {
            Level::ERROR
        };
        rec!(lvl, Scope::Session, "session.resources", "session.resource_refused", "Actual resource preparation ended before binding queued input", diagnostic::session_context(&self.identity()), fault: fault; phase: "preparing", config_revision: s.info.config_revision, controller_revision: s.controller_revision, next_step_len: s.inbox.total_next_step_len() as u64, next_turn_len: s.inbox.total_next_turn_len() as u64)
    }
    pub(in crate::session) fn scheduling_record(
        &self,
        s: &SessionState,
        prev: Schedule,
        reason: &'static str,
        op: Option<&OperationId>,
    ) -> Option<Record> {
        let cur = Schedule::capture(s);
        if prev == cur {
            return None;
        }
        let res = match cur.residency {
            Residency::Unloaded => "unloaded",
            Residency::Loading => "loading",
            Residency::Loaded => "loaded",
            Residency::Unloading => "unloading",
        };
        Some(
            rec!(Level::DEBUG, Scope::Session, "session.controller", "session.scheduling_changed", "Session owner published changed scheduling facts", self.sched_ctx(s, op); reason: reason, controller_revision: s.controller_revision, paused: cur.paused, parent_paused: cur.parent_paused, unloaded_with_input: cur.unloaded_with_input, residency: res, blocked: cur.blocked, next_step_len: s.inbox.total_next_step_len() as u64, next_turn_len: s.inbox.total_next_turn_len() as u64),
        )
    }
    pub(in crate::session) fn pause_transition_record(
        &self,
        s: &SessionState,
        prev: Schedule,
        reason: &'static str,
        op: Option<&OperationId>,
    ) -> Option<Record> {
        let cur = Schedule::capture(s);
        let paused = cur.paused || cur.parent_paused;
        if (prev.paused || prev.parent_paused) == paused {
            return None;
        }
        let (ev_name, msg) = if paused {
            ("session.paused", "Session scheduling paused")
        } else {
            ("session.resumed", "Session scheduling resumed")
        };
        Some(
            rec!(Level::INFO, Scope::Session, "session.controller", ev_name, msg, self.sched_ctx(s, op); reason: reason, paused: cur.paused, parent_paused: cur.parent_paused, controller_revision: s.controller_revision),
        )
    }
}
