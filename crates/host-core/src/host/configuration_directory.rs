//! Directory input is parsed before mutation, then delegated to each existing
//! owner. Its aggregate result is deliberately not a cross-object transaction.
use super::*;
use crate::config::{AgentDefinition, LoadedConfiguration, load_config_directory};
use crate::persistence::disk;
use crate::storage::{DataRoot, HostConfiguration, configuration_fingerprint};
use std::path::{Path, PathBuf};

pub(super) type ConfiguredOwners = BTreeMap<String, (Arc<AgentOwner>, AgentInfo)>;
fn cfg_err(kind: FaultKind, msg: impl Into<String>) -> Fault {
    Fault::new(kind, msg)
}

async fn load_and_prepare_dir<F, Fut>(
    dir: PathBuf,
    prepare: F,
) -> Result<(LoadedConfiguration, PreparedHostConfiguration), Fault>
where
    F: FnOnce(HostConfig) -> Fut,
    Fut: std::future::Future<Output = Result<PreparedHostConfiguration, Fault>>,
{
    let mut loaded = tokio::task::spawn_blocking(move || load_config_directory(dir))
        .await
        .map_err(|_| {
            cfg_err(
                FaultKind::HostInternalUnexpected,
                "config directory reader ended",
            )
        })??;
    let cand = prepare(loaded.host.clone()).await?;
    if cand.config != loaded.host {
        cand.abort_processes().await?;
        return Err(crate::configuration::invalid(
            "resource preparation changed directory values",
        ));
    }
    let res = cand.resources.clone();
    let agents = tokio::task::spawn_blocking(move || {
        loaded
            .agents
            .into_iter()
            .map(|mut a| {
                a.config = res.prepare_directory_agent_config(a.config)?;
                Ok(a)
            })
            .collect::<Result<Vec<_>, Fault>>()
    })
    .await
    .map_err(|_| {
        cfg_err(
            FaultKind::HostInternalUnexpected,
            "Agent validation panicked",
        )
    })
    .and_then(|result| result);
    loaded.agents = match agents {
        Ok(agents) => agents,
        Err(fault) => {
            cand.abort_processes().await?;
            return Err(fault);
        }
    };
    Ok((loaded, cand))
}

impl Host {
    pub async fn open_directory_configured<F, Fut>(
        data_root: impl AsRef<Path>,
        config_dir: impl AsRef<Path>,
        prepare: F,
    ) -> Result<Arc<Self>, Fault>
    where
        F: FnOnce(HostConfig) -> Fut,
        Fut: std::future::Future<Output = Result<PreparedHostConfiguration, Fault>>,
    {
        let p = data_root.as_ref().to_path_buf();
        let root = disk(FaultKind::HostStorageUnavailable, move || {
            DataRoot::acquire(p)
        })
        .await?;
        let (loaded, cand) =
            load_and_prepare_dir(config_dir.as_ref().to_path_buf(), prepare).await?;
        let rd = root.clone();
        let prev = disk(FaultKind::HostStorageUnavailable, move || {
            rd.load_host::<HostConfig>()
        })
        .await?;
        let (rec, agents) = match prev {
            Some(mut rec) => {
                let HostConfiguration::File { fingerprint: pfp } = &rec.data.configuration else {
                    return Err(crate::configuration::invalid(
                        "inline Host cannot open as file-managed",
                    ));
                };
                let fp = configuration_fingerprint(&loaded.host)
                    .map_err(|e| crate::configuration::invalid(e.to_string()))?;
                let agents = super::persistent::read_agents(root.host(rec.id.clone())).await?;
                super::persistent::validate_sources(&agents, Some(&loaded.agents))?;
                if pfp != &fp {
                    rec.data.config_revision =
                        rec.data.config_revision.checked_add(1).ok_or_else(|| {
                            cfg_err(FaultKind::HostInternalUnexpected, "revision exhausted")
                        })?;
                    rec.data.configuration = HostConfiguration::File { fingerprint: fp };
                }
                (rec, agents)
            }
            None => {
                let id = HostId::new()
                    .map_err(|e| cfg_err(FaultKind::HostInternalUnexpected, e.to_string()))?;
                (
                    HostRecord::file(id, &loaded.host, 0)
                        .map_err(|e| crate::configuration::invalid(e.to_string()))?,
                    Vec::new(),
                )
            }
        };
        let (store, saved) = (root.host(rec.id.clone()), rec.clone());
        let st = store.clone();
        disk(FaultKind::HostStorageUnavailable, move || {
            st.save_host(&saved)
        })
        .await?;
        let owner = Self::construct(
            rec.id,
            rec.data.config_revision,
            cand,
            Some(store),
            HostLifecycle::Starting,
        )?;
        owner
            .configuration_directory
            .set(loaded.directory)
            .expect("new Host dir binding");
        owner
            .load_persistent_agents_owned(agents, &loaded.agents)
            .await?;
        let existing = owner.configured_agents_owned()?;
        for res in owner
            .apply_directory_agents(loaded.agents, existing, &Self::operation_id()?)
            .await
        {
            if let AgentConfigurationResult::Failed { error, .. } = res {
                return Err(error);
            }
            if let AgentConfigurationResult::Created { receipt, .. } = res
                && (!receipt.result.steps.agent.succeeded()
                    || !receipt.result.steps.session.succeeded())
            {
                for s in [receipt.result.steps.agent, receipt.result.steps.session] {
                    if let CreateStep::Failed { error } = s {
                        return Err(error);
                    }
                }
                return Err(cfg_err(
                    FaultKind::HostStorageUnavailable,
                    "configured Agent creation incomplete",
                ));
            }
        }
        owner.complete_persistent_open().await?;
        Ok(owner)
    }

    pub(super) async fn prepare_directory_reload(
        &self,
        dir: PathBuf,
        prep: Arc<dyn crate::configuration::HostConfigurationPreparer>,
    ) -> Result<
        (
            LoadedConfiguration,
            PreparedHostConfiguration,
            ConfiguredOwners,
        ),
        Fault,
    > {
        let (loaded, cand) =
            load_and_prepare_dir(dir, move |h| async move { prep.prepare(h).await }).await?;
        let existing = match self.configured_agents_owned() {
            Ok(existing) => existing,
            Err(fault) => {
                cand.abort_processes().await?;
                return Err(fault);
            }
        };
        for key in existing.keys() {
            if !loaded.agents.iter().any(|d| &d.key == key) {
                cand.abort_processes().await?;
                return Err(crate::configuration::invalid(format!(
                    "missing Agent declaration for key {key}"
                )));
            }
        }
        Ok((loaded, cand, existing))
    }

    pub(super) fn configured_agents_owned(&self) -> Result<ConfiguredOwners, Fault> {
        let agents: Vec<_> = {
            let s = self.lock_state();
            if let Some(f) = s
                .load_failures
                .values()
                .next()
                .or_else(|| s.configuration_creation_failures.values().next())
            {
                return Err(f.clone());
            }
            s.agents.values().cloned().collect()
        };
        let mut keyed = BTreeMap::new();
        for a in agents {
            let info = a.configuration_info_owned();
            if let Some(src) = &info.configuration_source
                && keyed.insert(src.key.clone(), (a, info)).is_some()
            {
                return Err(crate::configuration::invalid("duplicate configuration key"));
            }
        }
        Ok(keyed)
    }

    pub(super) async fn apply_directory_agents(
        self: &Arc<Self>,
        defs: Vec<AgentDefinition>,
        mut existing: ConfiguredOwners,
        op: &OperationId,
    ) -> Vec<AgentConfigurationResult> {
        use AgentConfigurationResult as R;
        let mut results = Vec::with_capacity(defs.len());
        for def in defs {
            let key = def.key.clone();
            let entry = if let Some((agent, orig)) = existing.remove(&key) {
                let same = orig.name == def.name
                    && orig.config == def.config
                    && orig.configuration_source.is_some();
                let src = AgentConfigurationSource { key: key.clone() };
                match agent
                    .apply_configuration_owned(orig.config_revision, def.name, def.config, src, op)
                    .await
                {
                    Ok(i) if same => R::Unchanged {
                        key,
                        agent_id: i.id,
                        config_revision: i.config_revision,
                    },
                    Ok(i) => R::Updated {
                        key,
                        agent_id: i.id,
                        config_revision: i.config_revision,
                    },
                    Err(error) => R::Failed {
                        key,
                        agent_id: Some(orig.id),
                        error,
                    },
                }
            } else {
                let res = match Self::operation_id() {
                    Ok(cop) => self.create_configured_agent_owned(def, cop).await,
                    Err(e) => Err(e),
                };
                match res {
                    Ok(r) => R::Created {
                        key,
                        receipt: Box::new(r),
                    },
                    Err(error) => R::Failed {
                        key,
                        agent_id: None,
                        error,
                    },
                }
            };
            results.push(entry);
        }
        results
    }

    pub(super) async fn reconcile_missing_session_models_owned(
        self: &Arc<Self>,
    ) -> Result<(), Fault> {
        let host_cfg = self.configuration.snapshot().config.clone();
        if host_cfg.models.is_empty() {
            return Ok(());
        }
        let agents: Vec<_> = self.lock_state().agents.values().cloned().collect();
        let mut first = None;
        for agent in agents {
            let defs = agent.configuration_info_owned().config.session_defaults;
            for session in agent.session_handles() {
                if let Err(f) = session
                    .reconcile_missing_model_owned(&host_cfg, &defs)
                    .await
                {
                    first.get_or_insert(f);
                }
            }
        }
        first.map_or(Ok(()), Err)
    }
}
