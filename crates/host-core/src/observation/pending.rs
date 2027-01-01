//! Only complete ordinary running snapshots may supersede a still-pending
//! snapshot. Facts and non-running states fence the entire ordered tail.
use super::{ObservationEvent, StateEvent};
use minicore_host_protocol::*;

pub(crate) struct Running<K> {
    key: K,
    binding: BindingRevision,
    controller: ControllerRevision,
    runner: u64,
}
pub(crate) type Borrowed<'a> = Running<(&'a SessionIdentity, &'a LoadId, &'a TurnId)>;
pub(crate) type EncodedRunning = Running<(SessionIdentity, LoadId, TurnId)>;

pub(crate) fn running(event: &ObservationEvent) -> Option<Borrowed<'_>> {
    let ObservationEvent::State(StateEvent::Session { source, data }) = event else {
        return None;
    };
    let work = &data.owned_work;
    if data.lifecycle != SessionLifecycle::Open
        || data.status != SessionStatus::Running
        || data.scheduling != Scheduling::Auto
        || data.residency != Residency::Loaded
        || !data.pending_interactions.is_empty()
        || !data.pause_reasons.is_empty()
        || data.block_reason.is_some()
        || data.end_reason.is_some()
        || data.deletion.is_some()
        || data.pending_reconcile_operation_id.is_some()
        || work.preparing
        || work.tool_cleanup
        || work.compaction.is_some()
        || work.result_handoff
        || data
            .delegation
            .as_ref()
            .is_some_and(|d| d.terminal.is_some())
    {
        return None;
    }
    Some(Running {
        key: (
            source,
            data.load_id.as_ref()?,
            data.active_turn_id.as_ref()?,
        ),
        binding: data.binding_revision,
        controller: data.controller_revision,
        runner: data.runner_revision,
    })
}

impl<K> Running<K> {
    fn map<T>(self, f: impl FnOnce(K) -> T) -> Running<T> {
        Running {
            key: f(self.key),
            binding: self.binding,
            controller: self.controller,
            runner: self.runner,
        }
    }
}
impl Borrowed<'_> {
    pub(crate) fn owned(self) -> EncodedRunning {
        self.map(|(s, l, t)| (s.clone(), l.clone(), t.clone()))
    }
}
impl EncodedRunning {
    pub(crate) fn borrowed(&self) -> Borrowed<'_> {
        Running {
            key: (&self.key.0, &self.key.1, &self.key.2),
            binding: self.binding,
            controller: self.controller,
            runner: self.runner,
        }
    }
}

/// Only inspect the unsent suffix (at most 128 entries). Remove the old entry
/// and append at the new arrival position; never move a new revision before a fact.
pub(crate) fn superseded<'a>(
    new: Option<Borrowed<'_>>,
    mut tail: impl DoubleEndedIterator<Item = Option<Borrowed<'a>>> + ExactSizeIterator,
) -> Option<usize> {
    let new = new?;
    while let Some(old) = tail.next_back() {
        let old = old?;
        if old.key.0.session_id == new.key.0.session_id {
            return (old.key == new.key
                && old.binding == new.binding
                && old.controller <= new.controller
                && old.runner <= new.runner)
                .then_some(tail.len());
        }
    }
    None
}

#[cfg(test)]
pub(crate) fn test_running(source: SessionIdentity) -> ObservationEvent {
    use crate::types::SessionStateData;
    let data: SessionStateData = serde_json::from_value(serde_json::json!({
        "binding_revision":1, "external_continuity":{"kind":"none"},
        "owned_work":{"model":true,"tools":[],"preparing":false,"compaction":null,"tool_cleanup":false,"result_handoff":false},
        "mode":"memory", "controller_revision":1, "lifecycle":"open", "status":"running",
        "scheduling":"auto","pause_reasons":[],"residency":"loaded","load_id":LoadId::new().unwrap(),
        "runner_revision":1,"active_turn_id":TurnId::new().unwrap(),
        "pending_interactions":[],"next_step":[],"next_turn":[]
    })).unwrap();
    ObservationEvent::State(StateEvent::Session {
        source,
        data: Box::new(data),
    })
}
