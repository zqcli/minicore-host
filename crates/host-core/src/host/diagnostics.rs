//! The application owns output; a Host can only read its process-wide health.
use super::Host;
use crate::diagnostics::{Record, event};
use minicore_host_diagnostics::{Context, EventData, Scope};
use minicore_host_diagnostics::{Health, LoggingState, LoggingStatus};
use minicore_host_protocol::*;
use tracing::Level;

impl Host {
    /// Bind the application's shared process-pipeline health once.
    ///
    /// This is a trusted embedding hook, not a client operation. It neither
    /// installs a subscriber nor transfers the writer guard. All Hosts bound
    /// to the same pipeline report the same process counters. Shutting down or
    /// dropping a Host never shuts down that pipeline.
    pub fn bind_logging_health(&self, health: Health) -> Result<(), Health> {
        self.logging_health.set(health)
    }

    pub(super) fn logging_status(&self) -> LoggingStatus {
        self.logging_health.get().map_or(
            LoggingStatus {
                status: LoggingState::Disabled,
                dropped_records: None,
                write_failures: None,
            },
            Health::snapshot,
        )
    }
}

impl Host {
    pub(super) fn diagnostic_context(&self) -> Context {
        Context {
            host_id: Some(self.id.clone()),
            host_incarnation: Some(self.incarnation.clone()),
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
                Scope::Host,
                "host.owner",
                name,
                "Host lifecycle boundary committed",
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
    pub(super) fn agent_created_record(&self, context: Context, mode: StorageMode) -> Record {
        Record::new(
            event(
                Level::INFO,
                Scope::Agent,
                "host.owner",
                "agent.created",
                "Agent published by its direct Host owner",
                &["mode", "phase"],
            ),
            EventData::default()
                .context(context)
                .attribute("mode", mode_name(mode))
                .attribute("phase", "published"),
        )
    }
    pub(super) fn agent_removed_record(&self, id: &AgentId, mode: StorageMode) -> Record {
        Record::new(
            event(
                Level::INFO,
                Scope::Host,
                "host.owner",
                "host.agent_removed",
                "Host removed its retired Agent from the direct owner index",
                &["mode", "phase"],
            ),
            EventData::default()
                .context(Context {
                    agent_id: Some(id.clone()),
                    ..self.diagnostic_context()
                })
                .attribute("mode", mode_name(mode))
                .attribute("phase", "removed"),
        )
    }
    pub(super) fn shutdown_failure_record(
        &self,
        phase: &'static str,
        mode: StorageMode,
        operation: &OperationId,
        fault: &Fault,
    ) -> Record {
        Record::new(
            event(
                Level::ERROR,
                Scope::Host,
                "host.owner",
                "host.shutdown_failed",
                "Host could not join its owned shutdown work",
                &["mode", "phase"],
            ),
            EventData::default()
                .context(Context {
                    operation_id: Some(operation.clone()),
                    ..self.diagnostic_context()
                })
                .fault(fault)
                .attribute("mode", mode_name(mode))
                .attribute("phase", phase),
        )
    }
    pub(super) fn creation_failure_record(
        &self,
        context: Context,
        mode: StorageMode,
        phase: &'static str,
        fault: &Fault,
        forwarded: bool,
    ) -> Record {
        let level = if forwarded {
            Level::DEBUG
        } else if matches!(
            fault.kind(),
            Some(
                FaultKind::HostStorageUnavailable
                    | FaultKind::HostInternalUnexpected
                    | FaultKind::AgentInternalUnexpected
            )
        ) {
            Level::ERROR
        } else {
            Level::WARN
        };
        Record::new(
            event(
                level,
                Scope::Host,
                "host.owner",
                if fault.kind() == Some(FaultKind::SessionResourceMissing) {
                    "host.resources_refused"
                } else {
                    "agent.creation_failed"
                },
                "Agent creation did not complete its requested phase",
                &["mode", "phase", "forwarded"],
            ),
            EventData::default()
                .context(context)
                .fault(fault)
                .attribute("mode", mode_name(mode))
                .attribute("phase", phase)
                .attribute("forwarded", forwarded),
        )
    }

    pub(super) fn host_ready_record(&self, mode: StorageMode) -> Record {
        let (agents, agents_failed) = {
            let state = self.state.lock().expect("Host mutex poisoned");
            (
                state.agents.values().cloned().collect::<Vec<_>>(),
                state.load_failures.len() as u64,
            )
        };
        let mut sessions_loaded = 0u64;
        let mut sessions_failed = 0u64;
        for agent in &agents {
            let (loaded, failed) = agent.recovery_counts_owned();
            sessions_loaded += loaded as u64;
            sessions_failed += failed as u64;
        }
        let snapshot = self.configuration.snapshot();
        Record::new(
            event(
                Level::INFO,
                Scope::Host,
                "host.owner",
                "host.ready",
                "Host initialized and ready",
                &[
                    "mode",
                    "agents_loaded",
                    "agents_failed",
                    "sessions_loaded",
                    "sessions_failed",
                    "models_count",
                    "tools_count",
                ],
            ),
            EventData::default()
                .context(self.diagnostic_context())
                .attribute("mode", mode_name(mode))
                .attribute("agents_loaded", agents.len() as u64)
                .attribute("agents_failed", agents_failed)
                .attribute("sessions_loaded", sessions_loaded)
                .attribute("sessions_failed", sessions_failed)
                .attribute("models_count", snapshot.config.models.len() as u64)
                .attribute("tools_count", snapshot.tools.len() as u64),
        )
    }

    pub(super) fn recovery_item_failed_record(&self, agent_id: &AgentId, fault: &Fault) -> Record {
        Record::new(
            event(
                Level::ERROR,
                Scope::Host,
                "host.owner",
                "host.recovery_item_failed",
                "Persisted Agent record could not be loaded during Host startup",
                &["item_kind"],
            ),
            EventData::default()
                .context(Context {
                    agent_id: Some(agent_id.clone()),
                    ..self.diagnostic_context()
                })
                .fault(fault)
                .attribute("item_kind", "agent"),
        )
    }

    pub(super) fn reload_started_record(
        &self,
        operation_id: Option<&OperationId>,
        expected_revision: ConfigRevision,
    ) -> Record {
        Record::new(
            event(
                Level::INFO,
                Scope::Host,
                "host.config",
                "host.reload_started",
                "Host configuration reload accepted",
                &["expected_revision"],
            ),
            EventData::default()
                .context(Context {
                    operation_id: operation_id.cloned(),
                    ..self.diagnostic_context()
                })
                .attribute("expected_revision", expected_revision),
        )
    }

    pub(super) fn reload_restart_required_record(
        &self,
        operation_id: Option<&OperationId>,
        config_revision: ConfigRevision,
        fields: &[RestartField],
    ) -> Record {
        let field_values: Vec<minicore_host_diagnostics::LogScalar> = fields
            .iter()
            .map(|field| {
                minicore_host_diagnostics::LogScalar::String(
                    match field {
                        RestartField::RemoteListen => "remote_listen",
                        RestartField::Logging => "logging",
                    }
                    .into(),
                )
            })
            .collect();
        Record::new(
            event(
                Level::WARN,
                Scope::Host,
                "host.config",
                "host.reload_restart_required",
                "Host configuration reload requires a process restart",
                &["config_revision", "fields"],
            ),
            EventData::default()
                .context(Context {
                    operation_id: operation_id.cloned(),
                    ..self.diagnostic_context()
                })
                .attribute("config_revision", config_revision)
                .attribute("fields", field_values),
        )
    }

    pub(super) fn reload_failed_record(
        &self,
        operation_id: Option<&OperationId>,
        config_revision: ConfigRevision,
        save_failed: bool,
        fault: &Fault,
    ) -> Record {
        Record::new(
            event(
                Level::ERROR,
                Scope::Host,
                "host.config",
                "host.reload_failed",
                "Host configuration reload failed; previous configuration remains active",
                &["config_revision", "save_failed"],
            ),
            EventData::default()
                .context(Context {
                    operation_id: operation_id.cloned(),
                    ..self.diagnostic_context()
                })
                .fault(fault)
                .attribute("config_revision", config_revision)
                .attribute("save_failed", save_failed),
        )
    }

    pub(super) fn reload_settled_record(
        &self,
        operation_id: Option<&OperationId>,
        result: &crate::HostReloadResult,
    ) -> Option<Record> {
        let (level, name, message, revision, agents, session_error) = match result {
            crate::HostReloadResult::Applied {
                config_revision,
                agents,
            } => (
                Level::INFO,
                "host.reload_applied",
                "Host configuration reload applied",
                *config_revision,
                agents.as_slice(),
                None,
            ),
            crate::HostReloadResult::PartiallyApplied {
                config_revision,
                agents,
                session_error,
            } => (
                Level::WARN,
                "host.reload_partial",
                "Host configuration reload applied with partial Agent or Session failures",
                *config_revision,
                agents.as_slice(),
                session_error.as_ref(),
            ),
            _ => return None,
        };
        let mut created = 0u64;
        let mut updated = 0u64;
        let mut unchanged = 0u64;
        let mut failed = 0u64;
        let mut first_agent_fault = None;
        for agent in agents {
            match agent {
                AgentConfigurationResult::Created { receipt, .. } => {
                    if receipt.result.steps.agent.succeeded()
                        && receipt.result.steps.session.succeeded()
                    {
                        created += 1;
                    } else {
                        failed += 1;
                        if first_agent_fault.is_none() {
                            for step in [&receipt.result.steps.agent, &receipt.result.steps.session]
                            {
                                if let CreateStep::Failed { error } = step {
                                    first_agent_fault = Some(error);
                                    break;
                                }
                            }
                        }
                    }
                }
                AgentConfigurationResult::Updated { .. } => updated += 1,
                AgentConfigurationResult::Unchanged { .. } => unchanged += 1,
                AgentConfigurationResult::Failed { error, .. } => {
                    failed += 1;
                    if first_agent_fault.is_none() {
                        first_agent_fault = Some(error);
                    }
                }
            }
        }
        let mut data = EventData::default()
            .context(Context {
                operation_id: operation_id.cloned(),
                ..self.diagnostic_context()
            })
            .attribute("config_revision", revision)
            .attribute("agents_created", created)
            .attribute("agents_updated", updated)
            .attribute("agents_unchanged", unchanged)
            .attribute("agents_failed", failed)
            .attribute("has_session_error", session_error.is_some());
        if let Some(fault) = session_error.or(first_agent_fault) {
            data = data.fault(fault);
        }
        Some(Record::new(
            event(
                level,
                Scope::Host,
                "host.config",
                name,
                message,
                &[
                    "config_revision",
                    "agents_created",
                    "agents_updated",
                    "agents_unchanged",
                    "agents_failed",
                    "has_session_error",
                ],
            ),
            data,
        ))
    }

    pub(super) fn network_selected_record(&self, result: &NetworkSelectResult) -> Record {
        let mut data = EventData::default()
            .context(self.diagnostic_context())
            .attribute("default_network", result.default_network.as_str())
            .attribute("effective_network", result.effective_network.as_str());
        if let Some(provider) = &result.provider {
            data = data.attribute("provider", provider.as_str());
        } else {
            data = data.attribute("provider", "all");
        }
        if let Some(active) = &result.active_network {
            data = data.attribute("network", active.as_str());
        }
        Record::new(
            event(
                Level::INFO,
                Scope::Host,
                "host.network",
                "host.network_selected",
                "Host outbound network override updated",
                &[
                    "provider",
                    "network",
                    "effective_network",
                    "default_network",
                ],
            ),
            data,
        )
    }
}
fn mode_name(mode: StorageMode) -> &'static str {
    match mode {
        StorageMode::Memory => "memory",
        StorageMode::Persistent => "persistent",
    }
}
