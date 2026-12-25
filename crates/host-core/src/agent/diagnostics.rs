//! Direct-owner diagnostic facts; no owner or message body enters a Record.
use super::*;
use crate::diagnostics::{Record, event};
use minicore_host_runtime::diagnostics::{Context, EventData, Scope, diagnostic_events};
use tracing::Level;

diagnostic_events! {
    const SESSION_REMOVED: (Level::INFO, Scope::Agent, "agent.owner", "agent.session_removed", "Agent removed its retired Session from the direct owner index", ["mode", "phase"]);
    const RESOURCE_RELEASE_FAILED: (Level::ERROR, Scope::Agent, "agent.owner", "agent.resource_release_failed", "Agent could not finish its owned resource release", ["mode", "phase"]);
    const RECOVERY_ITEM_FAILED: (Level::ERROR, Scope::Agent, "agent.owner", "agent.recovery_item_failed", "Persisted Session record could not be loaded during Agent startup", ["item_kind", "storage_issue"]);
    const SESSION_CLOSE_FAILED: (Level::ERROR, Scope::Session, "agent.owner", "session.close_failed", "Agent owner could not finish closing Session", ["phase"]);
    const SESSION_DELETE_ACCEPTED: (Level::INFO, Scope::Session, "agent.owner", "session.delete_accepted", "Agent owner accepted Session deletion", ["mode", "close"]);
    const SESSION_DELETE_FINISHED: (Level::INFO, Scope::Session, "agent.owner", "session.delete_finished", "Agent owner completed Session deletion", ["mode"]);
    const SESSION_DELETE_FAILED: (Level::ERROR, Scope::Session, "agent.owner", "session.delete_failed", "Agent owner failed to delete Session", ["mode"]);
    const AGENT_DELETE_ACCEPTED: (Level::INFO, Scope::Agent, "agent.owner", "agent.delete_accepted", "Agent owner accepted Agent deletion", ["mode", "cascade", "close", "sessions_count"]);
    const AGENT_DELETE_FAILED: (Level::ERROR, Scope::Agent, "agent.owner", "agent.delete_failed", "Agent owner failed to delete Agent", ["mode"]);
    const SESSION_FORKED: (Level::INFO, Scope::Session, "agent.owner", "session.forked", "Agent owner forked Session from historical branch", ["origin_session_id", "origin_turn_id", "placement", "inherited_records"]);
}

macro_rules! rec {
    ($spec:expr, $data:expr $(, $k:expr => $v:expr)*) => { Record::new($spec, $data$(.attribute($k, $v))*) };
}

impl AgentOwner {
    pub(crate) fn diagnostic_context(&self) -> Context {
        Context {
            host_id: Some(self.host_id.clone()),
            host_incarnation: Some(self.incarnation.clone()),
            agent_id: Some(self.id.clone()),
            ..Context::default()
        }
    }
    fn d(&self, sid: Option<&SessionId>, op: Option<&OperationId>) -> EventData {
        EventData::default().context(Context {
            session_id: sid.cloned(),
            operation_id: op.cloned(),
            ..self.diagnostic_context()
        })
    }
    pub(super) fn lifecycle_record(
        &self,
        name: &'static str,
        phase: &'static str,
        m: StorageMode,
        op: Option<OperationId>,
    ) -> Record {
        rec!(event(Level::INFO, Scope::Agent, "agent.owner", name, "Agent lifecycle boundary committed", &["mode", "phase"]), self.d(None, op.as_ref()), "mode" => mn(m), "phase" => phase)
    }
    pub(super) fn session_removed_record(
        &self,
        id: &SessionId,
        m: StorageMode,
        op: Option<&OperationId>,
    ) -> Record {
        rec!(SESSION_REMOVED, self.d(Some(id), op), "mode" => mn(m), "phase" => "removed")
    }
    pub(super) fn resource_release_failure_record(
        &self,
        phase: &'static str,
        m: StorageMode,
        op: Option<&OperationId>,
        f: &Fault,
    ) -> Record {
        rec!(RESOURCE_RELEASE_FAILED, self.d(None, op).fault(f), "mode" => mn(m), "phase" => phase)
    }
    pub(super) fn metadata_refusal_record(&self, op: Option<OperationId>, f: &Fault) -> Record {
        let m = self.lock_state().info.mode;
        let lvl = if f.kind() == Some(FaultKind::AgentInternalUnexpected) {
            Level::ERROR
        } else {
            Level::WARN
        };
        let name = if f.kind() == Some(FaultKind::SessionResourceMissing) {
            "agent.resources_refused"
        } else {
            "agent.metadata_update_failed"
        };
        rec!(event(lvl, Scope::Agent, "agent.owner", name, "Agent could not prepare metadata resources", &["mode", "phase"]), self.d(None, op.as_ref()).fault(f), "mode" => mn(m), "phase" => "resources")
    }
    pub(super) fn metadata_result_record(
        &self,
        ctx: Context,
        info: &AgentInfo,
        fault: Option<&Fault>,
    ) -> Record {
        let mut d = EventData::default()
            .context(ctx)
            .attribute("mode", mn(info.mode))
            .attribute("config_revision", info.config_revision);
        let (lvl, name) = if let Some(f) = fault {
            d = d.fault(f).attribute("phase", "failed");
            (Level::ERROR, "agent.metadata_save_failed")
        } else {
            let p = match info.mode {
                StorageMode::Memory => "not_applicable",
                StorageMode::Persistent => "persisted",
            };
            d = d
                .attribute("phase", "committed")
                .attribute("persistence", p);
            (Level::INFO, "agent.metadata_committed")
        };
        Record::new(
            event(
                lvl,
                Scope::Agent,
                "agent.owner",
                name,
                "Agent settled its metadata write",
                &["mode", "phase", "config_revision", "persistence"],
            ),
            d,
        )
    }
    pub(crate) fn session_creation_record(
        &self,
        ctx: Context,
        m: Option<StorageMode>,
        phase: &'static str,
        fault: Option<&Fault>,
    ) -> Record {
        let (lvl, name) = match fault {
            None => (Level::INFO, "session.created"),
            Some(f) if f.kind() == Some(FaultKind::SessionResourceMissing) => {
                (Level::WARN, "agent.resources_refused")
            }
            Some(f)
                if matches!(
                    f.kind(),
                    Some(
                        FaultKind::HostStorageUnavailable
                            | FaultKind::SessionHistoryWriteFailed
                            | FaultKind::AgentInternalUnexpected
                    )
                ) =>
            {
                (Level::ERROR, "session.creation_failed")
            }
            Some(_) => (Level::WARN, "session.creation_failed"),
        };
        let mut d = EventData::default().context(ctx).attribute("phase", phase);
        if let Some(m) = m {
            d = d.attribute("mode", mn(m));
        }
        if let Some(f) = fault {
            d = d.fault(f);
        }
        Record::new(
            event(
                lvl,
                Scope::Agent,
                "agent.owner",
                name,
                "Direct Agent owner settled a Session creation boundary",
                &["mode", "phase"],
            ),
            d,
        )
    }
    pub(crate) fn recovery_item_failed_record(&self, id: &SessionId, f: &Fault) -> Record {
        rec!(RECOVERY_ITEM_FAILED, self.d(Some(id), None).fault(f), "item_kind" => "session", "storage_issue" => f.message())
    }
    pub(super) fn session_close_failed_record(
        &self,
        id: &SessionId,
        op: Option<&OperationId>,
        f: &Fault,
    ) -> Record {
        rec!(SESSION_CLOSE_FAILED, self.d(Some(id), op).fault(f), "phase" => "close")
    }
    pub(super) fn session_delete_accepted_record(
        &self,
        id: &SessionId,
        m: StorageMode,
        close: bool,
        op: &OperationId,
    ) -> Record {
        rec!(SESSION_DELETE_ACCEPTED, self.d(Some(id), Some(op)), "mode" => mn(m), "close" => close)
    }
    pub(super) fn session_delete_finished_record(
        &self,
        id: &SessionId,
        m: StorageMode,
        op: &OperationId,
    ) -> Record {
        rec!(SESSION_DELETE_FINISHED, self.d(Some(id), Some(op)), "mode" => mn(m))
    }
    pub(super) fn session_delete_failed_record(
        &self,
        id: &SessionId,
        m: StorageMode,
        op: &OperationId,
        f: &Fault,
    ) -> Record {
        rec!(SESSION_DELETE_FAILED, self.d(Some(id), Some(op)).fault(f), "mode" => mn(m))
    }
    pub(super) fn agent_delete_accepted_record(
        &self,
        m: StorageMode,
        scope: &AgentDeleteScope,
        op: &OperationId,
    ) -> Record {
        let (c, cl, n) = match scope {
            AgentDeleteScope::Empty {} => (false, false, 0u64),
            AgentDeleteScope::Sessions { session_ids, close } => {
                (true, *close, session_ids.len() as u64)
            }
        };
        rec!(AGENT_DELETE_ACCEPTED, self.d(None, Some(op)), "mode" => mn(m), "cascade" => c, "close" => cl, "sessions_count" => n)
    }
    pub(super) fn agent_delete_failed_record(
        &self,
        m: StorageMode,
        op: &OperationId,
        f: &Fault,
    ) -> Record {
        rec!(AGENT_DELETE_FAILED, self.d(None, Some(op)).fault(f), "mode" => mn(m))
    }
    pub(super) fn session_forked_record(
        &self,
        new_id: &SessionId,
        orig: &SessionId,
        turn: Option<&TurnId>,
        pl: SessionForkPlacement,
        inh: usize,
        op: &OperationId,
    ) -> Record {
        let p = match pl {
            SessionForkPlacement::Child => "child",
            SessionForkPlacement::Sibling => "sibling",
        };
        let mut r = rec!(SESSION_FORKED, self.d(Some(new_id), Some(op)), "origin_session_id" => orig.as_str(), "placement" => p, "inherited_records" => inh as u64);
        if let Some(t) = turn {
            r = r.map_data(|d| d.attribute("origin_turn_id", t.as_str()));
        }
        r
    }
}

pub(super) fn mn(m: StorageMode) -> &'static str {
    match m {
        StorageMode::Memory => "memory",
        StorageMode::Persistent => "persistent",
    }
}
