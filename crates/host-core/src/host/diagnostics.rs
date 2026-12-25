//! The application owns output; a Host can only read its process-wide health.
use super::Host;
use crate::diagnostics::{Record, event};
use crate::session::SessionController;
use minicore_host_protocol::*;
use minicore_host_runtime::diagnostics::{
    Context, EventData, Health, LogScalar, LoggingState, LoggingStatus, Scope, diagnostic_events,
};
use tracing::Level;

diagnostic_events! {
    const AUTOMATION_FAILED: (Level::ERROR, Scope::Host, "host.owner", "host.automation_activation_failed", "Host could not activate automation for a published extension", ["extension_id", "generation"]);
    const AGENT_CREATED: (Level::INFO, Scope::Agent, "host.owner", "agent.created", "Agent published by its direct Host owner", ["mode", "phase"]);
    const AGENT_REMOVED: (Level::INFO, Scope::Host, "host.owner", "host.agent_removed", "Host removed its retired Agent from the direct owner index", ["mode", "phase"]);
    const SHUTDOWN_FAILED: (Level::ERROR, Scope::Host, "host.owner", "host.shutdown_failed", "Host could not join its owned shutdown work", ["mode", "phase"]);
    const HOST_READY: (Level::INFO, Scope::Host, "host.owner", "host.ready", "Host initialized and ready", ["mode", "agents_loaded", "agents_failed", "sessions_loaded", "sessions_failed", "models_count", "tools_count"]);
    const RECOVERY_ITEM_FAILED: (Level::ERROR, Scope::Host, "host.owner", "host.recovery_item_failed", "Persisted object could not be loaded during Host startup", ["item_kind", "storage_issue"]);
    const RELOAD_STARTED: (Level::INFO, Scope::Host, "host.config", "host.reload_started", "Host configuration reload accepted", ["expected_revision"]);
    const RELOAD_RESTART_REQUIRED: (Level::WARN, Scope::Host, "host.config", "host.reload_restart_required", "Host configuration reload requires a process restart", ["config_revision", "fields"]);
    const RELOAD_FAILED: (Level::ERROR, Scope::Host, "host.config", "host.reload_failed", "Host configuration reload failed; previous configuration remains active", ["config_revision", "save_failed"]);
    const NETWORK_SELECTED: (Level::INFO, Scope::Host, "host.network", "host.network_selected", "Host outbound network override updated", ["provider", "network", "effective_network", "default_network"]);
    const USAGE_RETENTION_FAILED: (Level::ERROR, Scope::Host, "host.usage", "usage.retention_failed", "Host could not persist retained Session usage", []);
}

macro_rules! rec { ($s:expr, $d:expr $(, $k:expr => $v:expr)*) => { Record::new($s, $d$(.attribute($k, $v))*) }; }
fn mn(m: StorageMode) -> &'static str {
    if m == StorageMode::Memory {
        "memory"
    } else {
        "persistent"
    }
}

impl Host {
    pub fn bind_logging_health(&self, h: Health) -> Result<(), Health> {
        self.logging_health.set(h)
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
    pub(super) fn diagnostic_context(&self) -> Context {
        Context {
            host_id: Some(self.id.clone()),
            host_incarnation: Some(self.incarnation.clone()),
            ..Context::default()
        }
    }
    fn d(&self, op: Option<&OperationId>, aid: Option<&AgentId>) -> EventData {
        EventData::default().context(Context {
            operation_id: op.cloned(),
            agent_id: aid.cloned(),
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
        rec!(event(Level::INFO, Scope::Host, "host.owner", name, "Host lifecycle boundary", &["mode", "phase"]), self.d(op.as_ref(), None), "mode" => mn(m), "phase" => phase)
    }
    pub(super) fn automation_failure_record(
        &self,
        id: &ExtensionId,
        generation: u64,
        fault: &Fault,
    ) -> Record {
        rec!(AUTOMATION_FAILED, self.d(None, None).fault(fault), "extension_id" => id.as_str(), "generation" => generation)
    }
    pub(super) fn agent_created_record(&self, ctx: Context, m: StorageMode) -> Record {
        rec!(AGENT_CREATED, EventData::default().context(ctx), "mode" => mn(m), "phase" => "published")
    }
    pub(super) fn agent_removed_record(&self, id: &AgentId, m: StorageMode) -> Record {
        rec!(AGENT_REMOVED, self.d(None, Some(id)), "mode" => mn(m), "phase" => "removed")
    }
    pub(super) fn shutdown_failure_record(
        &self,
        phase: &'static str,
        m: StorageMode,
        op: &OperationId,
        f: &Fault,
    ) -> Record {
        rec!(SHUTDOWN_FAILED, self.d(Some(op), None).fault(f), "mode" => mn(m), "phase" => phase)
    }
    pub(super) fn creation_failure_record(
        &self,
        ctx: Context,
        m: StorageMode,
        phase: &'static str,
        f: &Fault,
        fwd: bool,
    ) -> Record {
        let lvl = match f.kind() {
            _ if fwd => Level::DEBUG,
            Some(
                FaultKind::HostStorageUnavailable
                | FaultKind::HostInternalUnexpected
                | FaultKind::AgentInternalUnexpected,
            ) => Level::ERROR,
            _ => Level::WARN,
        };
        let name = if f.kind() == Some(FaultKind::SessionResourceMissing) {
            "host.resources_refused"
        } else {
            "agent.creation_failed"
        };
        let spec = event(
            lvl,
            Scope::Host,
            "host.owner",
            name,
            "Agent creation incomplete",
            &["mode", "phase", "forwarded"],
        );
        rec!(spec, EventData::default().context(ctx).fault(f), "mode" => mn(m), "phase" => phase, "forwarded" => fwd)
    }
    pub(super) fn host_ready_record(&self, m: StorageMode) -> Record {
        let (agents, af) = {
            let s = self.lock_state();
            (s.agents.len(), s.load_failures.len() as u64)
        };
        let (sl, sf) = self.recovery_counts();
        let snap = self.configuration.snapshot();
        rec!(HOST_READY, self.d(None, None), "mode" => mn(m), "agents_loaded" => agents as u64, "agents_failed" => af, "sessions_loaded" => sl, "sessions_failed" => sf, "models_count" => snap.config.models.len() as u64, "tools_count" => snap.tools.len() as u64)
    }
    pub(super) fn recovery_item_failed_record(&self, aid: &AgentId, f: &Fault) -> Record {
        rec!(RECOVERY_ITEM_FAILED, self.d(None, Some(aid)).fault(f), "item_kind" => "agent")
    }
    pub(super) fn unassigned_session_failed_record(&self, id: &SessionId, f: &Fault) -> Record {
        let data = EventData::default()
            .context(Context {
                session_id: Some(id.clone()),
                ..self.diagnostic_context()
            })
            .fault(f);
        rec!(RECOVERY_ITEM_FAILED, data, "item_kind" => "session", "storage_issue" => f.message())
    }
    pub(super) fn reload_started_record(
        &self,
        op: Option<&OperationId>,
        rev: ConfigRevision,
    ) -> Record {
        rec!(RELOAD_STARTED, self.d(op, None), "expected_revision" => rev)
    }
    pub(super) fn reload_restart_required_record(
        &self,
        op: Option<&OperationId>,
        rev: ConfigRevision,
        fields: &[RestartField],
    ) -> Record {
        let vals: Vec<_> = fields
            .iter()
            .map(|f| {
                LogScalar::String(
                    match f {
                        RestartField::RemoteListen => "remote_listen",
                        RestartField::Logging => "logging",
                    }
                    .into(),
                )
            })
            .collect();
        rec!(RELOAD_RESTART_REQUIRED, self.d(op, None), "config_revision" => rev, "fields" => vals)
    }
    pub(super) fn reload_failed_record(
        &self,
        op: Option<&OperationId>,
        rev: ConfigRevision,
        save_failed: bool,
        f: &Fault,
    ) -> Record {
        rec!(RELOAD_FAILED, self.d(op, None).fault(f), "config_revision" => rev, "save_failed" => save_failed)
    }
    pub(super) fn reload_settled_record(
        &self,
        op: Option<&OperationId>,
        res: &crate::HostReloadResult,
    ) -> Option<Record> {
        use crate::HostReloadResult::*;
        use AgentConfigurationResult as A;
        let (lvl, name, msg, rev, agents, se) = match res {
            Applied {
                config_revision: r,
                agents: a,
            } => (
                Level::INFO,
                "host.reload_applied",
                "Host reload applied",
                *r,
                a.as_slice(),
                None,
            ),
            PartiallyApplied {
                config_revision: r,
                agents: a,
                session_error: se,
            } => (
                Level::WARN,
                "host.reload_partial",
                "Host reload partial",
                *r,
                a.as_slice(),
                se.as_ref(),
            ),
            _ => return None,
        };
        let (mut c, mut first) = ([0u64; 4], None);
        for a in agents {
            match a {
                A::Created { receipt, .. } => {
                    let s = &receipt.result.steps;
                    let e = [&s.agent, &s.session].into_iter().find_map(|x| match x {
                        CreateStep::Failed { error } => Some(error),
                        _ => None,
                    });
                    c[if e.is_some() { 3 } else { 0 }] += 1;
                    first = first.or(e);
                }
                A::Updated { .. } => c[1] += 1,
                A::Unchanged { .. } => c[2] += 1,
                A::Failed { error, .. } => {
                    c[3] += 1;
                    first = first.or(Some(error));
                }
            }
        }
        let keys = &[
            "config_revision",
            "agents_created",
            "agents_updated",
            "agents_unchanged",
            "agents_failed",
            "has_session_error",
        ];
        let mut d = rec!(event(lvl, Scope::Host, "host.config", name, msg, keys), self.d(op, None), "config_revision" => rev, "agents_created" => c[0], "agents_updated" => c[1], "agents_unchanged" => c[2], "agents_failed" => c[3], "has_session_error" => se.is_some());
        if let Some(f) = se.or(first) {
            d = d.map_data(|data| data.fault(f));
        }
        Some(d)
    }
    pub(super) fn network_selected_record(&self, r: &NetworkSelectResult) -> Record {
        let mut d = rec!(NETWORK_SELECTED, self.d(None, None), "default_network" => r.default_network.as_str(), "effective_network" => r.effective_network.as_str(), "provider" => r.provider.as_deref().unwrap_or("all"));
        if let Some(a) = &r.active_network {
            d = d.map_data(|data| data.attribute("network", a.as_str()));
        }
        d
    }
    pub(super) fn usage_retention_failed_record(&self, s: &SessionController, f: &Fault) -> Record {
        let mut ctx = self.diagnostic_context();
        (ctx.agent_id, ctx.session_id) = (Some(s.agent_id()), Some(s.id.clone()));
        rec!(
            USAGE_RETENTION_FAILED,
            EventData::default().context(ctx).fault(f)
        )
    }
}
