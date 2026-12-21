//! Host-owned publication of completely prepared configuration candidates.
use super::*;
use crate::configuration::{
    ConfigurationState, DIRECT_NETWORK, HostReloadResult, ModelDescription, ProviderDescription,
    PublishedConfiguration,
};
use crate::persistence::disk;
use futures_util::FutureExt;
use minicore_host_runtime::tools::ToolSpec;
use std::panic::AssertUnwindSafe;
use tokio::sync::oneshot;

fn cfg_err(kind: FaultKind, msg: impl Into<String>) -> Fault {
    Fault::new(kind, msg)
}

fn filter_candidate_overrides(
    cand: &PreparedHostConfiguration,
    overrides: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut next = overrides.clone();
    next.retain(|provider, network| {
        cand.config
            .providers
            .get(provider)
            .is_some_and(|p| p.api.uses_http())
            && (network.as_str() == DIRECT_NETWORK || cand.config.network.contains_key(network))
            && cand.resources.check_network(network).is_ok()
    });
    next
}

fn describe_providers(s: &ConfigurationState) -> Vec<ProviderDescription> {
    s.snapshot
        .config
        .provider_descriptions(&s.provider_network_overrides)
}
fn describe_models(snap: &PublishedConfiguration) -> Vec<ModelDescription> {
    let mut m: Vec<_> = snap
        .config
        .models
        .iter()
        .map(|x| snap.config.model_description(x))
        .collect();
    m.sort_by(|a, b| a.model.cmp(&b.model));
    m
}

impl Host {
    /// Before accepting turns, exclude an embedder credential's environment
    /// variable name (never its value) from local tool launches for this Host.
    pub fn exclude_tool_environment_variable(&self, name: &str) {
        self.configuration
            .tool_environment
            .include([name.to_owned()]);
    }

    pub fn config_get(&self, c: &CallerContext) -> Result<HostConfigDescription, Fault> {
        self.access.read(c, || {
            let st = self.config_state();
            let s = &st.snapshot;
            let remote = RemoteDescription {
                listen: s.config.remote.listen,
                access_key_env: s.config.remote.access_key_env.clone(),
            };
            Ok(HostConfigDescription {
                config_revision: s.revision,
                default_model: s.config.default_model.clone(),
                selected_network: s.config.effective_default_network().to_owned(),
                providers: describe_providers(&st),
                models: describe_models(s),
                networks: super::network::describe_networks(s),
                workspace_roots: s.config.workspace_roots.clone(),
                logging: s.config.logging.clone(),
                remote: (!remote.is_empty()).then_some(remote),
            })
        })
    }
    pub fn provider_list(&self, c: &CallerContext) -> Result<Vec<ProviderDescription>, Fault> {
        self.access
            .read(c, || Ok(describe_providers(&self.config_state())))
    }
    pub fn model_list(&self, c: &CallerContext) -> Result<Vec<ModelDescription>, Fault> {
        self.access
            .read(c, || Ok(describe_models(&self.configuration.snapshot())))
    }
    pub fn tool_list(&self, c: &CallerContext) -> Result<Vec<ToolSpec>, Fault> {
        self.access
            .read(c, || Ok(self.configuration.snapshot().tools.clone()))
    }
    pub fn tool_list_for_agent(
        &self,
        c: &CallerContext,
        t: &AgentRef,
    ) -> Result<Vec<ToolSpec>, Fault> {
        self.selected_tools(c, &self.agent_info(c, t)?.config.session_defaults.tools)
    }
    pub fn tool_list_for_session(
        &self,
        c: &CallerContext,
        t: &SessionTarget,
    ) -> Result<Vec<ToolSpec>, Fault> {
        self.selected_tools(c, &self.session_info(c, t)?.config.tools)
    }
    fn selected_tools(
        &self,
        c: &CallerContext,
        sel: &[ToolBinding],
    ) -> Result<Vec<ToolSpec>, Fault> {
        let snapshot = self.access.read(c, || Ok(self.configuration.snapshot()))?;
        let resources = ConfigurationOwner::resources(&snapshot)?;
        let avail = &snapshot.tools;
        let mut res: Vec<_> = sel
            .iter()
            .filter(|b| !resources.dormant_tool(&b.name))
            .map(|b| {
                avail
                    .binary_search_by(|s| s.name().as_str().cmp(&b.name))
                    .map(|index| avail[index].clone())
                    .map_err(|_| {
                        cfg_err(
                            FaultKind::SessionResourceMissing,
                            format!("selected tool {} is not configured", b.name),
                        )
                    })
            })
            .collect::<Result<_, _>>()?;
        res.sort_by(|a, b| a.name().cmp(b.name()));
        Ok(res)
    }

    async fn run_cfg_task<T: Send + 'static>(
        &self,
        fut: impl std::future::Future<Output = T> + Send + 'static,
    ) -> Result<T, Fault> {
        let rt = tokio::runtime::Handle::try_current().map_err(|_| {
            cfg_err(
                FaultKind::HostLifecycleUnavailable,
                "reload requires live Tokio runtime",
            )
        })?;
        let (tx, rx) = oneshot::channel();
        rt.spawn(async move {
            let _ = tx.send(fut.await);
        });
        rx.await.map_err(|_| {
            cfg_err(
                FaultKind::HostInternalUnexpected,
                "Host config owner ended without result",
            )
        })
    }

    pub(super) fn can_reload_directory(&self, cfg: &ConfigurationState) -> bool {
        self.configuration_directory.get().is_some() && cfg.preparer.is_some()
    }

    pub async fn reload(
        self: &Arc<Self>,
        caller: &CallerContext,
        req: HostReloadRequest,
    ) -> Result<HostReloadResult, Fault> {
        let (dir, prep) = {
            let cfg = self.config_state();
            if !self.can_reload_directory(&cfg) {
                return Err(cfg_err(
                    FaultKind::HostMethodUnavailable,
                    "Host reload requires a startup config directory and resource preparer",
                ));
            }
            (
                self.configuration_directory.get().expect("checked").clone(),
                cfg.preparer.clone().expect("checked"),
            )
        };
        self.claim_configuration(caller, req.expected_revision, None, Some(&req.operation_id))?;
        self.reload_started_record(Some(&req.operation_id), req.expected_revision)
            .emit();
        let (owner, store, op_id, expected) = (
            Arc::clone(self),
            self.store(),
            req.operation_id,
            req.expected_revision,
        );
        self.run_cfg_task(async move {
            AssertUnwindSafe(async {
                let prepared = owner.prepare_directory_reload(dir, Arc::clone(&prep)).await;
                drop(prep);
                let (loaded, cand, existing) = match prepared {
                    Ok(w) => w,
                    Err(f) => return owner.finish_cfg_failure(Some(&op_id), f, None, false),
                };
                if let Some(r) = owner.check_restart(&cand, expected, Some(&op_id)).await {
                    return r;
                }
                let rev = expected + 1;
                if let Err(f) = owner
                    .publish_configuration(cand, rev, store, Some(&op_id))
                    .await
                {
                    return HostReloadResult::Failed {
                        config_revision: expected,
                        error: f,
                    };
                }
                let agents = owner
                    .apply_directory_agents(loaded.agents, existing, &op_id)
                    .await;
                owner.activate_automation_extensions();
                owner.settle_reload_result(rev, agents, Some(&op_id)).await
            })
            .catch_unwind()
            .await
            .unwrap_or_else(|_| {
                owner.finish_cfg_failure(
                    Some(&op_id),
                    cfg_err(FaultKind::HostInternalUnexpected, "Host reload panicked"),
                    None,
                    false,
                )
            })
        })
        .await
    }

    /// Preparation can already launch process extensions. Before preparing with a
    /// fresh builder, bind `with_environment_exclusions(self.tool_environment_exclusions())`
    /// so those launches also filter this Host's historical credential names.
    pub async fn reload_configuration(
        self: &Arc<Self>,
        caller: &CallerContext,
        expected: ConfigRevision,
        cand: PreparedHostConfiguration,
    ) -> Result<HostReloadResult, Fault> {
        if self.configuration_directory.get().is_some() {
            cand.abort_processes().await?;
            return Err(cfg_err(
                FaultKind::HostMethodUnavailable,
                "directory-bound Hosts reload via host.reload",
            ));
        }
        match self.claim_configuration(caller, expected, Some(&cand.config), None) {
            Ok(None) => {}
            result => {
                cand.abort_processes().await?;
                return result.map(|res| res.expect("restart required"));
            }
        }
        let (owner, store) = (Arc::clone(self), self.store());
        self.run_cfg_task(async move {
            let rev = expected + 1;
            owner.publish_configuration(cand, rev, store, None).await?;
            Ok(owner.settle_reload_result(rev, Vec::new(), None).await)
        })
        .await?
    }

    async fn check_restart(
        &self,
        candidate: &PreparedHostConfiguration,
        rev: ConfigRevision,
        op: Option<&OperationId>,
    ) -> Option<HostReloadResult> {
        let fields = self
            .configuration
            .snapshot()
            .config
            .restart_changes(candidate.config());
        if fields.is_empty() {
            return None;
        }
        if let Err(fault) = candidate.abort_processes().await {
            return Some(self.finish_cfg_failure(op, fault, None, false));
        }
        let rec = self.reload_restart_required_record(op, rev, &fields);
        self.config_state().saving = false;
        rec.emit();
        self.changed.notify_waiters();
        Some(HostReloadResult::RestartRequired {
            config_revision: rev,
            fields,
        })
    }

    async fn settle_reload_result(
        self: &Arc<Self>,
        rev: ConfigRevision,
        agents: Vec<AgentConfigurationResult>,
        op: Option<&OperationId>,
    ) -> HostReloadResult {
        let res = if agents.iter().any(|a| !a.succeeded()) {
            HostReloadResult::PartiallyApplied {
                config_revision: rev,
                agents,
                session_error: None,
            }
        } else {
            HostReloadResult::Applied {
                config_revision: rev,
                agents,
            }
        };
        let record = self.reload_settled_record(op, &res);
        self.config_state().saving = false;
        crate::diagnostics::emit(record);
        self.changed.notify_waiters();
        res
    }

    fn claim_configuration(
        &self,
        caller: &CallerContext,
        expected: ConfigRevision,
        cand: Option<&HostConfig>,
        op: Option<&OperationId>,
    ) -> Result<Option<HostReloadResult>, Fault> {
        let res = self.access.accept_business(caller, || {
            if self.lock_state().lifecycle != HostLifecycle::Running {
                return Err(cfg_err(
                    FaultKind::HostLifecycleUnavailable,
                    "Host config cannot change during shutdown",
                ));
            }
            let gate = self.coordinate();
            if !gate.rebind_reservations.is_empty() {
                return Err(cfg_err(
                    FaultKind::HostConfigConflict,
                    "Session rebinding in progress",
                ));
            }
            let mut st = self.config_state();
            if st.snapshot.revision != expected || st.saving || st.save_fault.is_some() {
                return Err(cfg_err(
                    FaultKind::HostConfigConflict,
                    "Host config changed or has unconfirmed save",
                ));
            }
            let fields = cand
                .map(|c| st.snapshot.config.restart_changes(c))
                .unwrap_or_default();
            if !fields.is_empty() {
                return Ok(Some(HostReloadResult::RestartRequired {
                    config_revision: expected,
                    fields,
                }));
            }
            expected.checked_add(1).ok_or_else(|| {
                cfg_err(
                    FaultKind::HostInternalUnexpected,
                    "configuration revision exhausted",
                )
            })?;
            st.saving = true;
            Ok(None)
        })?;
        if let Some(HostReloadResult::RestartRequired {
            config_revision,
            fields,
        }) = &res
        {
            self.reload_restart_required_record(op, *config_revision, fields)
                .emit();
        }
        Ok(res)
    }

    fn finish_cfg_failure(
        &self,
        op: Option<&OperationId>,
        fault: Fault,
        cand: Option<PreparedHostConfiguration>,
        save_failed: bool,
    ) -> HostReloadResult {
        let mut st = self.config_state();
        st.saving = false;
        if save_failed {
            (st.save_fault, st.failed_candidate) = (Some(fault.clone()), cand);
        }
        let rev = st.snapshot.revision;
        let rec = self.reload_failed_record(op, rev, save_failed, &fault);
        drop(st);
        rec.emit();
        self.changed.notify_waiters();
        HostReloadResult::Failed {
            config_revision: rev,
            error: fault,
        }
    }

    fn validated_overrides(
        &self,
        cand: &PreparedHostConfiguration,
    ) -> Result<BTreeMap<String, String>, Fault> {
        let overrides =
            filter_candidate_overrides(cand, &self.config_state().provider_network_overrides);
        cand.resources.validate_network_overrides(&overrides)?;
        Ok(overrides)
    }

    async fn publish_configuration(
        self: &Arc<Self>,
        mut cand: PreparedHostConfiguration,
        rev: ConfigRevision,
        store: Option<HostStore>,
        op: Option<&OperationId>,
    ) -> Result<(), Fault> {
        drop(cand.preparer.take());
        let supervisor = &self.configuration.supervisor;
        let id = crate::extensions::GenerationId(rev);
        let prepared = self
            .validated_overrides(&cand)
            .and_then(|_| cand.hooks.dispatcher())
            .and_then(|observers| {
                supervisor
                    .reserve(id, &cand.instances, Some(Arc::downgrade(&cand.resources)))
                    .map(|generation| (observers, generation))
            });
        let (observers, generation) = match prepared {
            Ok(prepared) => prepared,
            Err(fault) => {
                let fault = cand.abort_processes().await.err().unwrap_or(fault);
                self.finish_cfg_failure(op, fault.clone(), None, false);
                return Err(fault);
            }
        };
        #[cfg(test)]
        {
            let gate = self.configuration.save_gate.lock().unwrap().clone();
            if let Some(g) = gate {
                g.entered.add_permits(1);
                g.release.acquire().await.unwrap().forget();
            }
        }
        // Recheck after reservation without touching a possibly shared resolver.
        let pre_save_overrides = match self.validated_overrides(&cand) {
            Ok(overrides) => overrides,
            Err(fault) => {
                supervisor.retire(id);
                let fault = cand.abort_processes().await.err().unwrap_or(fault);
                supervisor.wait_retired(id).await;
                self.finish_cfg_failure(op, fault.clone(), None, false);
                return Err(fault);
            }
        };
        let persisted = store.is_some();
        if let Some(store) = store {
            let (dir, id, cfg) = (
                self.configuration_directory.get().is_some(),
                self.id.clone(),
                cand.config.clone(),
            );
            let saved = disk(FaultKind::HostStorageUnavailable, move || {
                let r = if dir {
                    HostRecord::file(id, &cfg, rev)?
                } else {
                    HostRecord::new(id, cfg, rev)
                };
                store.save_host(&r)
            })
            .await;
            if let Err(f) = saved {
                supervisor.retire(generation.id());
                self.finish_cfg_failure(op, f.clone(), Some(cand), true);
                return Err(f);
            }
            #[cfg(test)]
            {
                let gate = self.configuration.publish_gate.lock().unwrap().clone();
                if let Some(g) = gate {
                    g.entered.add_permits(1);
                    g.release.acquire().await.unwrap().forget();
                }
            }
        }
        let builtin_drivers = cand.resources.builtin_drivers();
        let old_generation = self
            .configuration
            .snapshot()
            .generation
            .as_ref()
            .map(|g| g.id().0);
        let published = self.access.publish_configuration_atomic(
            cand.access_key.take(),
            old_generation,
            || {
                let mut st = self.config_state();
                debug_assert!(st.saving && st.snapshot.revision + 1 == rev);
                let next_overrides =
                    filter_candidate_overrides(&cand, &st.provider_network_overrides);
                // A late selection can be valid for the old resolver only. The saved
                // configuration must still publish with the last validated map.
                let final_overrides = if next_overrides != pre_save_overrides
                    && cand
                        .resources
                        .validate_network_overrides(&next_overrides)
                        .is_err()
                {
                    pre_save_overrides
                } else {
                    next_overrides
                };
                supervisor.activate(&generation)?;
                cand.resources
                    .apply_network_overrides(final_overrides.clone());
                st.provider_network_overrides = final_overrides;
                self.configuration
                    .close_routes
                    .record_resolver(&cand.resources, builtin_drivers);
                if let Some(processes) = cand.pending_processes {
                    processes.published();
                }
                let snap = Arc::new(PublishedConfiguration {
                    automation_dispatcher: cand.automation_dispatcher,
                    extensions: cand.extensions,
                    generation: Some(generation),
                    hooks: cand.hooks,
                    observers,
                    config: cand.config,
                    revision: rev,
                    tools: cand.tools,
                    directories: cand.directories,
                    resources: Some(cand.resources),
                });
                self.configuration
                    .tool_environment
                    .include(cand.credential_names);
                Ok(std::mem::replace(&mut st.snapshot, snap))
            },
        );
        match published {
            Ok(old) => {
                if let Some(extensions) = &old.extensions {
                    extensions.deactivate_all_automation();
                }
                supervisor.retire(crate::extensions::GenerationId(old.revision));
                drop(old);
                self.changed.notify_waiters();
                Ok(())
            }
            Err(f) => {
                supervisor.retire(id);
                supervisor.wait_retired(id).await;
                self.finish_cfg_failure(op, f.clone(), None, persisted);
                Err(f)
            }
        }
    }
}
