use super::*;
use crate::config::AgentDefinition;
use crate::persistence::disk;
use crate::storage::AgentConfiguration;

pub(crate) struct PersistentAgent {
    pub record: AgentRecord,
    pub definition: Option<AgentDefinition>,
}

impl AgentOwner {
    pub(crate) async fn load_persistent(
        store: AgentStore,
        saved: PersistentAgent,
        incarnation: HostIncarnation,
        access: Arc<ConnectionRegistry>,
        resources: impl Into<OwnerResources>,
        changed: Arc<tokio::sync::Notify>,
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
        Ok(
            Self::from_record(record, values, store, incarnation, access, resources)
                .with_change_signal(changed),
        )
    }
    pub(crate) fn from_record(
        record: AgentRecord,
        values: (String, AgentConfig),
        store: AgentStore,
        incarnation: HostIncarnation,
        access: Arc<ConnectionRegistry>,
        resources: impl Into<OwnerResources>,
    ) -> Arc<Self> {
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
        };
        Self::build_owner(
            info,
            incarnation,
            access,
            resources,
            Some(store),
            Some(root_lease),
            true,
        )
    }
}
