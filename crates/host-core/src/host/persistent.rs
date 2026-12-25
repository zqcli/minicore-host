use super::*;
use crate::agent::PersistentAgent;
use crate::config::AgentDefinition;
use crate::persistence::disk;
use crate::storage::{
    AgentConfiguration, AgentRecord, DataRoot, HostConfiguration, SessionRecord, StorageError,
};
use std::path::Path;

type RecoveredSession = (SessionId, Result<SessionRecord, Fault>);

#[derive(Default)]
pub(super) struct StoredOwners {
    pub agents: BTreeMap<AgentId, StoredAgent>,
    unassigned: Vec<(SessionId, Fault)>,
}
pub(super) struct StoredAgent {
    pub record: Result<AgentRecord, Fault>,
    sessions: Vec<RecoveredSession>,
}

pub(super) async fn read_agents(store: HostStore) -> Result<StoredOwners, Fault> {
    disk(FaultKind::HostStorageUnavailable, move || {
        let mut saved = StoredOwners::default();
        for id in store.list_agents()? {
            let record = store
                .agent(id.clone(), StorageMode::Persistent)
                .load_after_host_check()
                .map_err(|e| Fault::new(FaultKind::AgentConfigInvalid, e.to_string()));
            saved.agents.insert(
                id,
                StoredAgent {
                    record,
                    sessions: Vec::new(),
                },
            );
        }
        store.visit_session_files(|id, file| {
            let failure = |(part, error): (&str, StorageError)| {
                // This message is also a structured-log attribute. Decoder and
                // I/O errors must not leak arbitrary persisted text or OS paths.
                let reason = match error {
                    StorageError::InvalidObject { .. } => "invalid session metadata".into(),
                    StorageError::InvalidHistory { .. } => "invalid session history".into(),
                    StorageError::Io {
                        operation, source, ..
                    } => format!("{operation}: {}", source.kind()),
                    other => other.to_string(), // remaining variants contain only constants/numbers
                };
                Fault::new(
                    FaultKind::SessionHistoryLoadFailed,
                    format!("sessions/{id}{part}: {reason}"),
                )
            };
            match file {
                Ok(file) => {
                    if let Some(agent) = saved.agents.get_mut(&file.owner) {
                        let result = match &agent.record {
                            Ok(_) => file
                                .restore(&store.session(id.clone(), StorageMode::Persistent))
                                .map_err(failure),
                            Err(f) => Err(f.clone()),
                        };
                        agent.sessions.push((id, result));
                    } else {
                        let f = failure(("/session.json", StorageError::OwnershipMismatch));
                        saved.unassigned.push((id, f));
                    }
                }
                Err(e) => {
                    let f = failure(e);
                    saved.unassigned.push((id, f));
                }
            }
            Ok(())
        })?;
        Ok(saved)
    })
    .await
}

pub(super) fn validate_sources(
    saved: &StoredOwners,
    defs: Option<&[AgentDefinition]>,
) -> Result<(), Fault> {
    let mut keys = std::collections::BTreeSet::new();
    for agent in saved.agents.values() {
        let Ok(rec) = &agent.record else {
            if defs.is_some() {
                return Err(agent.record.clone().unwrap_err());
            }
            continue;
        };
        if let AgentConfiguration::File { key, .. } = &rec.data.configuration {
            if !keys.insert(key) {
                return Err(crate::configuration::invalid("duplicate declaration key"));
            }
            if !defs.is_some_and(|items| items.iter().any(|i| &i.key == key)) {
                return Err(crate::configuration::invalid(format!(
                    "missing Agent declaration for key {key}"
                )));
            }
        }
    }
    Ok(())
}

impl Host {
    pub async fn open_persistent(
        path: impl AsRef<Path>,
        initial: HostSettings,
        resources: Arc<dyn ResourceResolver>,
    ) -> Result<Arc<Self>, Fault> {
        Self::open_configured(path, initial.into(), move |c| async move {
            PreparedHostConfiguration::new(c, resources, Vec::new(), None)
        })
        .await
    }

    pub async fn open_configured<F, Fut>(
        path: impl AsRef<Path>,
        initial: HostConfig,
        prepare: F,
    ) -> Result<Arc<Self>, Fault>
    where
        F: FnOnce(HostConfig) -> Fut,
        Fut: std::future::Future<Output = Result<PreparedHostConfiguration, Fault>>,
    {
        let path = path.as_ref().to_path_buf();
        let (store, record, fresh) = disk(FaultKind::HostStorageUnavailable, move || {
            let root = DataRoot::acquire(path)?;
            let (rec, fresh) = match root.load_host::<HostConfig>()? {
                Some(r) => (r, false),
                None => {
                    let id =
                        HostId::new().map_err(|e| crate::storage::StorageError::InvalidObject {
                            reason: e.to_string(),
                        })?;
                    (HostRecord::new(id, initial, 0), true)
                }
            };
            Ok((root.host(rec.id.clone()), rec, fresh))
        })
        .await?;
        let HostConfiguration::Inline { config } = &record.data.configuration else {
            return Err(crate::configuration::invalid(
                "file-managed Host requires configuration directory",
            ));
        };
        config.validate()?;
        let cand = prepare(config.clone()).await?;
        if cand.config != *config {
            return Err(crate::configuration::invalid(
                "resource preparation changed config",
            ));
        }
        let agents = if fresh {
            StoredOwners::default()
        } else {
            read_agents(store.clone()).await?
        };
        validate_sources(&agents, None)?;
        if fresh {
            let (s, r) = (store.clone(), record.clone());
            disk(FaultKind::HostStorageUnavailable, move || s.save_host(&r)).await?;
        }
        let owner = Self::construct(
            record.id,
            record.data.config_revision,
            cand,
            Some(store),
            HostLifecycle::Starting,
        )?;
        owner.load_persistent_agents_owned(agents, &[]).await?;
        owner.complete_persistent_open().await?;
        Ok(owner)
    }

    pub(super) async fn complete_persistent_open(self: &Arc<Self>) -> Result<(), Fault> {
        self.initialize_usage_on_open().await;
        self.lock_state().lifecycle = HostLifecycle::Running;
        self.lifecycle_record("host.started", "running", StorageMode::Persistent, None)
            .emit();
        self.host_ready_record(StorageMode::Persistent).emit();
        Ok(())
    }

    pub(super) async fn load_persistent_agents_owned(
        self: &Arc<Self>,
        saved: StoredOwners,
        defs: &[AgentDefinition],
    ) -> Result<(), Fault> {
        for (id, fault) in saved.unassigned {
            self.unassigned_session_failed_record(&id, &fault).emit();
            self.register_failure(id, None, fault);
        }
        for (id, saved) in saved.agents {
            let res = match saved.record {
                Err(f) => Err(f),
                Ok(record) => {
                    let definition = record
                        .data
                        .configuration
                        .source()
                        .and_then(|src| defs.iter().find(|i| i.key == src.key).cloned());
                    let store = self
                        .store()
                        .expect("persistent Host")
                        .agent(id.clone(), StorageMode::Persistent);
                    let data = PersistentAgent { record, definition };
                    AgentOwner::load_persistent(
                        store,
                        data,
                        self.incarnation.clone(),
                        Arc::clone(&self.access),
                        self.resources_owned()?,
                        Arc::clone(&self.changed),
                    )
                    .await
                }
            };
            match res {
                Ok(agent) => {
                    self.lock_state().agents.insert(id, agent.clone());
                    self.load_bound_sessions(&agent, saved.sessions)?;
                }
                Err(fault) => {
                    for (sid, _) in saved.sessions {
                        self.register_failure(sid, Some(id.clone()), fault.clone());
                    }
                    self.recovery_item_failed_record(&id, &fault).emit();
                    self.lock_state().load_failures.insert(id, fault);
                }
            }
        }
        Ok(())
    }
    fn load_bound_sessions(
        self: &Arc<Self>,
        agent: &AgentOwner,
        sessions: Vec<RecoveredSession>,
    ) -> Result<(), Fault> {
        let store = self.store().expect("persistent Host");
        for (id, loaded) in sessions {
            let child_store = store.session(id.clone(), StorageMode::Persistent);
            match loaded {
                Ok(record) => {
                    let inheritance = record.data.prompt_inheritance;
                    let session = SessionController::from_record(
                        record,
                        child_store,
                        self.id.clone(),
                        self.incarnation.clone(),
                        self.access.clone(),
                        self.resources_owned()?,
                        agent.enabled.clone(),
                        agent.lifecycle_epoch(),
                        true,
                    )
                    .notify_parent_on_change(self.changed.clone());
                    session.attach_agent_prompts(agent.agent_prompts.clone(), inheritance);
                    session.attach_usage_sink(
                        Arc::downgrade(self) as Weak<dyn crate::usage::SessionUsageSink>
                    );
                    self.register_session(session.clone());
                    session.publish_initial();
                }
                Err(fault) => {
                    agent.recovery_item_failed_record(&id, &fault).emit();
                    self.register_failure(id, Some(agent.id.clone()), fault);
                }
            }
        }
        Ok(())
    }

    pub fn agent_load_failures(&self, c: &CallerContext) -> Result<Vec<AgentLoadFailure>, Fault> {
        self.access.read(c, || {
            Ok(self
                .lock_state()
                .load_failures
                .iter()
                .map(|(id, f)| AgentLoadFailure {
                    agent_id: id.clone(),
                    fault: f.clone(),
                })
                .collect())
        })
    }
    pub fn session_load_failures(
        &self,
        c: &CallerContext,
        t: &AgentRef,
    ) -> Result<Vec<SessionLoadFailure>, Fault> {
        self.check_host(&t.host_id)?;
        self.agent(c, &t.agent_id)?;
        Ok(self.failures_for(&t.agent_id))
    }
}
