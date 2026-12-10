use super::*;
use crate::config::AgentDefinition;
use crate::persistence::disk;
use crate::storage::AgentConfiguration;
use std::sync::Weak;

pub(crate) struct PersistentAgent {
    pub record: AgentRecord,
    pub definition: Option<AgentDefinition>,
    pub sessions: Vec<SessionId>,
}

impl AgentOwner {
    pub(crate) async fn load_persistent(
        store: AgentStore,
        saved: PersistentAgent,
        incarnation: HostIncarnation,
        access: Arc<ConnectionRegistry>,
        resources: Arc<dyn ResourceResolver>,
        changed: Arc<tokio::sync::Notify>,
        usage_sink: Weak<dyn crate::usage::SessionUsageSink>,
    ) -> Result<Arc<Self>, Fault> {
        let mut record = saved.record;
        let values = match &record.data.configuration {
            AgentConfiguration::Inline { name, config } => (name.clone(), config.clone()),
            AgentConfiguration::File { key, .. } => {
                let definition = saved
                    .definition
                    .filter(|item| &item.key == key)
                    .ok_or_else(|| {
                        Fault::new(
                            FaultKind::AgentConfigInvalid,
                            format!("missing Agent declaration for key {key}"),
                        )
                    })?;
                let configuration = AgentConfiguration::from_values(
                    definition.name.clone(),
                    definition.config.clone(),
                    record.data.configuration.source(),
                )
                .map_err(|error| Fault::new(FaultKind::AgentConfigInvalid, error.to_string()))?;
                if record.data.configuration != configuration {
                    record.data.configuration = configuration;
                    record.data.config_revision =
                        record.data.config_revision.checked_add(1).ok_or_else(|| {
                            Fault::new(
                                FaultKind::AgentInternalUnexpected,
                                "configuration revision exhausted",
                            )
                        })?;
                    let source = store.clone();
                    let candidate = record.clone();
                    disk(FaultKind::HostStorageUnavailable, move || {
                        source.save(&candidate)
                    })
                    .await?;
                }
                (definition.name, definition.config)
            }
        };
        let host_id = record.host_id.clone();
        let owner = Self::from_record(
            record,
            values,
            store.clone(),
            incarnation,
            access,
            resources,
        )
        .with_change_signal(changed);
        owner.attach_usage_sink(usage_sink.clone());
        for id in saved.sessions {
            let child_store =
                store
                    .session(id.clone(), StorageMode::Persistent)
                    .map_err(|error| {
                        Fault::new(FaultKind::SessionHistoryLoadFailed, error.to_string())
                    })?;
            let source = child_store.clone();
            let loaded = disk(FaultKind::SessionHistoryLoadFailed, move || source.load()).await;
            match loaded {
                Ok(record) => {
                    let sync_agent_prompts = record.data.parent.is_none();
                    let session = SessionController::from_record(
                        record,
                        child_store,
                        host_id.clone(),
                        owner.incarnation.clone(),
                        Arc::clone(&owner.access),
                        owner.resources_owned()?,
                        Arc::clone(&owner.enabled),
                        true, // Old edit snapshots were not durable.
                    )
                    .notify_parent_on_change(Arc::clone(&owner.changed));
                    session.attach_agent_prompts(
                        Arc::clone(&owner.agent_prompts),
                        sync_agent_prompts,
                        sync_agent_prompts,
                    );
                    session.attach_usage_sink(usage_sink.clone());
                    owner.lock_state().sessions.insert(id, Arc::clone(&session));
                    session.publish_initial();
                }
                Err(fault) => {
                    let record = owner.recovery_item_failed_record(&id, &fault);
                    owner.lock_state().load_failures.insert(id, fault);
                    record.emit();
                }
            }
        }
        Ok(owner)
    }
    pub(crate) fn recovery_counts_owned(&self) -> (usize, usize) {
        let state = self.lock_state();
        (state.sessions.len(), state.load_failures.len())
    }

    pub(crate) fn from_record(
        record: AgentRecord,
        values: (String, AgentConfig),
        store: AgentStore,
        incarnation: HostIncarnation,
        access: Arc<ConnectionRegistry>,
        resources: Arc<dyn ResourceResolver>,
    ) -> Arc<Self> {
        let record_base = record.clone();
        let root_lease: Arc<dyn Send + Sync> = Arc::new(store.clone());
        let info = AgentInfo {
            configuration_source: record.data.configuration.source(),
            deletion: None,
            id: record.id,
            host_id: record.host_id,
            name: values.0,
            mode: record.data.mode,
            lifecycle: AgentLifecycle::Active,
            config_revision: record.data.config_revision,
            config: values.1,
            default_session_id: record.data.default_session_id,
        };
        Self::build_owner(
            info,
            incarnation,
            access,
            resources,
            Some(store),
            Some(root_lease),
            Some(record_base),
            true,
        )
    }
    pub(crate) fn load_failures(
        &self,
        caller: &CallerContext,
    ) -> Result<Vec<SessionLoadFailure>, Fault> {
        self.access.read(caller, || {
            Ok(self
                .lock_state()
                .load_failures
                .iter()
                .map(|(id, fault)| SessionLoadFailure {
                    session_id: id.clone(),
                    fault: fault.clone(),
                })
                .collect())
        })
    }
}
