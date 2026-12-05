//! Direct-owner diagnostic facts; no owner or message body enters a Record.
use super::*;
use crate::diagnostics::{Record, event};
use minicore_host_diagnostics::{Context, EventData, Scope};
use tracing::Level;
impl AgentOwner {
    pub(crate) fn diagnostic_context(&self) -> Context {
        Context {
            host_id: Some(self.host_id.clone()),
            host_incarnation: Some(self.incarnation.clone()),
            agent_id: Some(self.id.clone()),
            ..Context::default()
        }
    }
    pub(super) fn lifecycle_record(
        &self,
        name: &'static str,
        phase: &'static str,
        mode: StorageMode,
        operation_id: Option<OperationId>,
    ) -> Record {
        Record::new(
            event(
                Level::INFO,
                Scope::Agent,
                "agent.owner",
                name,
                "Agent lifecycle boundary committed",
                &["mode", "phase"],
            ),
            EventData::default()
                .context(Context {
                    operation_id,
                    ..self.diagnostic_context()
                })
                .attribute("mode", mode_name(mode))
                .attribute("phase", phase),
        )
    }
    pub(super) fn metadata_accepted_record(&self, context: Context, info: &AgentInfo) -> Record {
        Record::new(
            event(
                Level::INFO,
                Scope::Agent,
                "agent.owner",
                "agent.metadata_save_accepted",
                "Agent accepted metadata save work",
                &["mode", "phase", "config_revision"],
            ),
            EventData::default()
                .context(context)
                .attribute("mode", mode_name(info.mode))
                .attribute("phase", "saving")
                .attribute("config_revision", info.config_revision),
        )
    }
    pub(super) fn session_removed_record(
        &self,
        id: &SessionId,
        mode: StorageMode,
        operation_id: Option<&OperationId>,
    ) -> Record {
        Record::new(
            event(
                Level::INFO,
                Scope::Agent,
                "agent.owner",
                "agent.session_removed",
                "Agent removed its retired Session from the direct owner index",
                &["mode", "phase"],
            ),
            EventData::default()
                .context(Context {
                    session_id: Some(id.clone()),
                    operation_id: operation_id.cloned(),
                    ..self.diagnostic_context()
                })
                .attribute("mode", mode_name(mode))
                .attribute("phase", "removed"),
        )
    }
    pub(super) fn resource_release_failure_record(
        &self,
        phase: &'static str,
        mode: StorageMode,
        operation_id: Option<&OperationId>,
        fault: &Fault,
    ) -> Record {
        Record::new(
            event(
                Level::ERROR,
                Scope::Agent,
                "agent.owner",
                "agent.resource_release_failed",
                "Agent could not finish its owned resource release",
                &["mode", "phase"],
            ),
            EventData::default()
                .context(Context {
                    operation_id: operation_id.cloned(),
                    ..self.diagnostic_context()
                })
                .fault(fault)
                .attribute("mode", mode_name(mode))
                .attribute("phase", phase),
        )
    }
    pub(super) fn metadata_refusal_record(
        &self,
        operation_id: Option<OperationId>,
        fault: &Fault,
    ) -> Record {
        let mode = self.state.lock().expect("Agent mutex poisoned").info.mode;
        Record::new(
            event(
                if fault.kind() == Some(FaultKind::AgentInternalUnexpected) {
                    Level::ERROR
                } else {
                    Level::WARN
                },
                Scope::Agent,
                "agent.owner",
                if fault.kind() == Some(FaultKind::SessionResourceMissing) {
                    "agent.resources_refused"
                } else {
                    "agent.metadata_update_failed"
                },
                "Agent could not prepare metadata resources",
                &["mode", "phase"],
            ),
            EventData::default()
                .context(Context {
                    operation_id,
                    ..self.diagnostic_context()
                })
                .fault(fault)
                .attribute("mode", mode_name(mode))
                .attribute("phase", "resources"),
        )
    }
    pub(super) fn metadata_result_record(
        &self,
        context: Context,
        info: &AgentInfo,
        fault: Option<&Fault>,
    ) -> Record {
        let mut data = EventData::default()
            .context(context)
            .attribute("mode", mode_name(info.mode))
            .attribute("config_revision", info.config_revision);
        let (level, name) = if let Some(fault) = fault {
            data = data.fault(fault).attribute("phase", "failed");
            (Level::ERROR, "agent.metadata_save_failed")
        } else {
            data = data.attribute("phase", "committed").attribute(
                "persistence",
                match info.mode {
                    StorageMode::Memory => "not_applicable",
                    StorageMode::Persistent => "persisted",
                },
            );
            (Level::INFO, "agent.metadata_committed")
        };
        Record::new(
            event(
                level,
                Scope::Agent,
                "agent.owner",
                name,
                "Agent settled its metadata write",
                &["mode", "phase", "config_revision", "persistence"],
            ),
            data,
        )
    }
    pub(crate) fn session_creation_record(
        &self,
        context: Context,
        mode: Option<StorageMode>,
        phase: &'static str,
        fault: Option<&Fault>,
    ) -> Record {
        let (level, name) = match fault {
            None => (Level::INFO, "session.created"),
            Some(fault) if fault.kind() == Some(FaultKind::SessionResourceMissing) => {
                (Level::WARN, "agent.resources_refused")
            }
            Some(fault)
                if matches!(
                    fault.kind(),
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
        let mut data = EventData::default()
            .context(context)
            .attribute("phase", phase);
        if let Some(mode) = mode {
            data = data.attribute("mode", mode_name(mode));
        }
        if let Some(fault) = fault {
            data = data.fault(fault);
        }
        Record::new(
            event(
                level,
                Scope::Agent,
                "agent.owner",
                name,
                "Direct Agent owner settled a Session creation boundary",
                &["mode", "phase"],
            ),
            data,
        )
    }

    pub(super) fn recovery_item_failed_record(
        &self,
        session_id: &SessionId,
        fault: &Fault,
    ) -> Record {
        Record::new(
            event(
                Level::ERROR,
                Scope::Agent,
                "agent.owner",
                "agent.recovery_item_failed",
                "Persisted Session record could not be loaded during Agent startup",
                &["item_kind"],
            ),
            EventData::default()
                .context(Context {
                    session_id: Some(session_id.clone()),
                    ..self.diagnostic_context()
                })
                .fault(fault)
                .attribute("item_kind", "session"),
        )
    }

    pub(super) fn session_close_failed_record(
        &self,
        session_id: &SessionId,
        operation: Option<&OperationId>,
        fault: &Fault,
    ) -> Record {
        Record::new(
            event(
                Level::ERROR,
                Scope::Session,
                "agent.owner",
                "session.close_failed",
                "Agent owner could not finish closing Session",
                &["phase"],
            ),
            EventData::default()
                .context(Context {
                    session_id: Some(session_id.clone()),
                    operation_id: operation.cloned(),
                    ..self.diagnostic_context()
                })
                .fault(fault)
                .attribute("phase", "close"),
        )
    }

    pub(super) fn session_delete_accepted_record(
        &self,
        session_id: &SessionId,
        mode: StorageMode,
        close: bool,
        operation: &OperationId,
    ) -> Record {
        Record::new(
            event(
                Level::INFO,
                Scope::Session,
                "agent.owner",
                "session.delete_accepted",
                "Agent owner accepted Session deletion",
                &["mode", "close"],
            ),
            EventData::default()
                .context(Context {
                    session_id: Some(session_id.clone()),
                    operation_id: Some(operation.clone()),
                    ..self.diagnostic_context()
                })
                .attribute("mode", mode_name(mode))
                .attribute("close", close),
        )
    }

    pub(super) fn session_delete_finished_record(
        &self,
        session_id: &SessionId,
        mode: StorageMode,
        operation: &OperationId,
    ) -> Record {
        Record::new(
            event(
                Level::INFO,
                Scope::Session,
                "agent.owner",
                "session.delete_finished",
                "Agent owner completed Session deletion",
                &["mode"],
            ),
            EventData::default()
                .context(Context {
                    session_id: Some(session_id.clone()),
                    operation_id: Some(operation.clone()),
                    ..self.diagnostic_context()
                })
                .attribute("mode", mode_name(mode)),
        )
    }

    pub(super) fn session_delete_failed_record(
        &self,
        session_id: &SessionId,
        mode: StorageMode,
        operation: &OperationId,
        fault: &Fault,
    ) -> Record {
        Record::new(
            event(
                Level::ERROR,
                Scope::Session,
                "agent.owner",
                "session.delete_failed",
                "Agent owner failed to delete Session",
                &["mode"],
            ),
            EventData::default()
                .context(Context {
                    session_id: Some(session_id.clone()),
                    operation_id: Some(operation.clone()),
                    ..self.diagnostic_context()
                })
                .fault(fault)
                .attribute("mode", mode_name(mode)),
        )
    }

    pub(super) fn agent_delete_accepted_record(
        &self,
        mode: StorageMode,
        scope: &AgentDeleteScope,
        operation: &OperationId,
    ) -> Record {
        let (cascade, close, sessions_count) = match scope {
            AgentDeleteScope::Empty {} => (false, false, 0u64),
            AgentDeleteScope::Sessions { session_ids, close } => {
                (true, *close, session_ids.len() as u64)
            }
        };
        Record::new(
            event(
                Level::INFO,
                Scope::Agent,
                "agent.owner",
                "agent.delete_accepted",
                "Agent owner accepted Agent deletion",
                &["mode", "cascade", "close", "sessions_count"],
            ),
            EventData::default()
                .context(Context {
                    operation_id: Some(operation.clone()),
                    ..self.diagnostic_context()
                })
                .attribute("mode", mode_name(mode))
                .attribute("cascade", cascade)
                .attribute("close", close)
                .attribute("sessions_count", sessions_count),
        )
    }

    pub(super) fn agent_delete_failed_record(
        &self,
        mode: StorageMode,
        operation: &OperationId,
        fault: &Fault,
    ) -> Record {
        Record::new(
            event(
                Level::ERROR,
                Scope::Agent,
                "agent.owner",
                "agent.delete_failed",
                "Agent owner failed to delete Agent",
                &["mode"],
            ),
            EventData::default()
                .context(Context {
                    operation_id: Some(operation.clone()),
                    ..self.diagnostic_context()
                })
                .fault(fault)
                .attribute("mode", mode_name(mode)),
        )
    }

    pub(super) fn session_forked_record(
        &self,
        new_session_id: &SessionId,
        origin_session_id: &SessionId,
        origin_turn_id: Option<&TurnId>,
        placement: SessionForkPlacement,
        inherited_records: usize,
        operation: &OperationId,
    ) -> Record {
        let mut data = EventData::default()
            .context(Context {
                session_id: Some(new_session_id.clone()),
                operation_id: Some(operation.clone()),
                ..self.diagnostic_context()
            })
            .attribute("origin_session_id", origin_session_id.as_str())
            .attribute(
                "placement",
                match placement {
                    SessionForkPlacement::Child => "child",
                    SessionForkPlacement::Sibling => "sibling",
                },
            )
            .attribute("inherited_records", inherited_records as u64);
        if let Some(turn_id) = origin_turn_id {
            data = data.attribute("origin_turn_id", turn_id.as_str());
        }
        Record::new(
            event(
                Level::INFO,
                Scope::Session,
                "agent.owner",
                "session.forked",
                "Agent owner forked Session from historical branch",
                &[
                    "origin_session_id",
                    "origin_turn_id",
                    "placement",
                    "inherited_records",
                ],
            ),
            data,
        )
    }
}
pub(super) fn mode_name(mode: StorageMode) -> &'static str {
    match mode {
        StorageMode::Memory => "memory",
        StorageMode::Persistent => "persistent",
    }
}
