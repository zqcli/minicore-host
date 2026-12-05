//! Directory input is parsed before mutation, then delegated to each existing
//! owner. Its aggregate result is deliberately not a cross-object transaction.
use super::*;
use crate::persistence::disk;
use minicore_host_config::{AgentDefinition, LoadedConfiguration, load_config_directory};
use minicore_host_storage::{DataRoot, HostConfiguration, configuration_fingerprint};
use std::path::{Path, PathBuf};

pub(super) type ConfiguredOwners = BTreeMap<String, (Arc<AgentOwner>, AgentInfo)>;

pub(super) async fn read_directory(directory: PathBuf) -> Result<LoadedConfiguration, Fault> {
    tokio::task::spawn_blocking(move || load_config_directory(directory))
        .await
        .map_err(|_| {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "configuration directory reader ended unexpectedly",
            )
        })?
}

pub(super) async fn validate_agents(
    candidate: &PreparedHostConfiguration,
    agents: &[AgentDefinition],
) -> Result<(), Fault> {
    let resources = candidate.resources.clone();
    let agents = agents.to_vec();
    tokio::task::spawn_blocking(move || {
        for agent in agents {
            let session = SessionConfig::from_agent(&agent.config, &SessionOverrides::default())
                .map_err(|error| {
                    Fault::new(
                        FaultKind::AgentConfigInvalid,
                        format!("Agent {}: {error}", agent.key),
                    )
                })?;
            resources.validate(&session)?;
        }
        Ok(())
    })
    .await
    .map_err(|_| {
        Fault::new(
            FaultKind::HostInternalUnexpected,
            "Agent configuration validation ended unexpectedly",
        )
    })?
}

impl Host {
    /// Bind one directory for this Host lifetime. Saved records supply stable
    /// identity and history; the complete current directory supplies defaults.
    pub async fn open_directory_configured<F, Fut>(
        data_root: impl AsRef<Path>,
        config_dir: impl AsRef<Path>,
        prepare: F,
    ) -> Result<Arc<Self>, Fault>
    where
        F: FnOnce(HostConfig) -> Fut,
        Fut: std::future::Future<Output = Result<PreparedHostConfiguration, Fault>>,
    {
        let path = data_root.as_ref().to_path_buf();
        let root = disk(FaultKind::HostStorageUnavailable, move || {
            DataRoot::acquire(path)
        })
        .await?;
        let loaded = read_directory(config_dir.as_ref().to_path_buf()).await?;
        let candidate = prepare(loaded.host.clone()).await?;
        if candidate.config != loaded.host {
            return Err(crate::configuration::invalid(
                "resource preparation changed directory configuration values",
            ));
        }
        validate_agents(&candidate, &loaded.agents).await?;
        let reading = root.clone();
        let previous = disk(FaultKind::HostStorageUnavailable, move || {
            reading.load_host::<HostConfig>()
        })
        .await?;
        let fingerprint = configuration_fingerprint(&loaded.host)
            .map_err(|error| crate::configuration::invalid(error.to_string()))?;
        let (record, agents) = match previous {
            Some(mut record) => {
                let HostConfiguration::File {
                    fingerprint: previous,
                } = &record.data.configuration
                else {
                    return Err(crate::configuration::invalid(
                        "inline Host cannot be opened as a file-managed Host",
                    ));
                };
                // Resolve all bound declarations before changing any saved identity
                // or configuration version. Missing files never trigger recovery.
                let agents = super::persistent::read_agents(root.host(record.id.clone())).await?;
                super::persistent::validate_sources(&agents, Some(&loaded.agents))?;
                if previous != &fingerprint {
                    record.data.config_revision =
                        record.data.config_revision.checked_add(1).ok_or_else(|| {
                            Fault::new(
                                FaultKind::HostInternalUnexpected,
                                "configuration revision exhausted",
                            )
                        })?;
                    record.data.configuration = HostConfiguration::File { fingerprint };
                }
                (record, agents)
            }
            None => (
                HostRecord::file(
                    HostId::new().map_err(|error| {
                        Fault::new(FaultKind::HostInternalUnexpected, error.to_string())
                    })?,
                    &loaded.host,
                    0,
                )
                .map_err(|error| crate::configuration::invalid(error.to_string()))?,
                Vec::new(),
            ),
        };
        let store = root.host(record.id.clone());
        let saving = store.clone();
        let saved = record.clone();
        disk(FaultKind::HostStorageUnavailable, move || {
            saving.save_host(&saved)
        })
        .await?;
        let owner = Self::construct(
            record.id,
            record.data.config_revision,
            candidate,
            Some(store),
            HostLifecycle::Starting,
        )?;
        owner
            .configuration_directory
            .set(loaded.directory)
            .expect("new Host directory binding");
        owner
            .load_persistent_agents_owned(agents, &loaded.agents)
            .await?;
        let existing = owner.configured_agents_owned()?;
        let results = owner
            .apply_directory_agents(loaded.agents, existing, &Self::operation_id()?)
            .await;
        for result in results {
            match result {
                AgentConfigurationResult::Failed { error, .. } => return Err(error),
                AgentConfigurationResult::Created { receipt, .. }
                    if !receipt.result.steps.agent.succeeded()
                        || !receipt.result.steps.session.succeeded() =>
                {
                    for step in [receipt.result.steps.agent, receipt.result.steps.session] {
                        if let CreateStep::Failed { error } = step {
                            return Err(error);
                        }
                    }
                    return Err(Fault::new(
                        FaultKind::HostStorageUnavailable,
                        "configured Agent creation did not complete",
                    ));
                }
                _ => {}
            }
        }
        owner.reconcile_missing_session_models_owned().await?;
        owner.state.lock().expect("Host mutex poisoned").lifecycle = HostLifecycle::Running;
        owner
            .lifecycle_record("host.started", "running", StorageMode::Persistent, None)
            .emit();
        owner.host_ready_record(StorageMode::Persistent).emit();
        Ok(owner)
    }

    pub(super) fn configured_agents_owned(&self) -> Result<ConfiguredOwners, Fault> {
        let agents = {
            let state = self.state.lock().expect("Host mutex poisoned");
            if let Some(fault) = state.load_failures.values().next() {
                return Err(fault.clone());
            }
            if let Some(fault) = state.configuration_creation_failures.values().next() {
                return Err(fault.clone());
            }
            state.agents.values().cloned().collect::<Vec<_>>()
        };
        let mut keyed = BTreeMap::new();
        for agent in agents {
            let info = agent.configuration_info_owned();
            if let Some(source) = &info.configuration_source
                && keyed.insert(source.key.clone(), (agent, info)).is_some()
            {
                return Err(crate::configuration::invalid(
                    "multiple persistent Agents claim the same configuration key",
                ));
            }
        }
        Ok(keyed)
    }

    pub(super) fn validate_directory_sources(
        definitions: &[AgentDefinition],
        existing: &ConfiguredOwners,
    ) -> Result<(), Fault> {
        for key in existing.keys() {
            if !definitions.iter().any(|definition| &definition.key == key) {
                return Err(crate::configuration::invalid(format!(
                    "missing Agent declaration for key {key}"
                )));
            }
        }
        Ok(())
    }

    pub(super) async fn apply_directory_agents(
        self: &Arc<Self>,
        definitions: Vec<AgentDefinition>,
        mut existing: ConfiguredOwners,
        operation: &OperationId,
    ) -> Vec<AgentConfigurationResult> {
        let mut results = Vec::new();
        for definition in definitions {
            let key = definition.key.clone();
            if let Some((agent, original)) = existing.remove(&key) {
                let unchanged = original.name == definition.name
                    && original.config == definition.config
                    && original.configuration_source.is_some();
                let result = agent
                    .apply_configuration_owned(
                        original.config_revision,
                        definition.name,
                        definition.config,
                        AgentConfigurationSource { key: key.clone() },
                        operation,
                    )
                    .await;
                results.push(match result {
                    Ok(info) if unchanged => AgentConfigurationResult::Unchanged {
                        key,
                        agent_id: info.id,
                        config_revision: info.config_revision,
                    },
                    Ok(info) => AgentConfigurationResult::Updated {
                        key,
                        agent_id: info.id,
                        config_revision: info.config_revision,
                    },
                    Err(error) => AgentConfigurationResult::Failed {
                        key,
                        agent_id: Some(original.id),
                        error,
                    },
                });
            } else {
                // The containing reload keeps its public correlation. A child
                // creation has its own native operation, carried by the nested
                // receipt, so receipt.get(reload_id) remains unambiguous.
                let created = match Self::operation_id() {
                    Ok(creation) => {
                        self.create_configured_agent_owned(definition, creation)
                            .await
                    }
                    Err(error) => Err(error),
                };
                results.push(match created {
                    Ok(receipt) => AgentConfigurationResult::Created {
                        key,
                        receipt: Box::new(receipt),
                    },
                    Err(error) => AgentConfigurationResult::Failed {
                        key,
                        agent_id: None,
                        error,
                    },
                });
            }
        }
        results
    }

    /// Migrates open Sessions whose saved model was removed or renamed out of
    /// `HostConfig.models` onto the resolved default model.
    pub(super) async fn reconcile_missing_session_models_owned(
        self: &Arc<Self>,
    ) -> Result<(), Fault> {
        let host_config = self.configuration.snapshot().config.clone();
        if host_config.models.is_empty() {
            return Ok(());
        }
        let agents: Vec<Arc<AgentOwner>> = self
            .state
            .lock()
            .expect("Host mutex poisoned")
            .agents
            .values()
            .cloned()
            .collect();
        let mut first_failure = None;
        for agent in agents {
            let defaults = agent.configuration_info_owned().config.session_defaults;
            for session in agent.session_handles() {
                if let Err(fault) = session
                    .reconcile_missing_model_owned(&host_config, &defaults)
                    .await
                {
                    first_failure.get_or_insert(fault);
                }
            }
        }
        first_failure.map_or(Ok(()), Err)
    }
}
