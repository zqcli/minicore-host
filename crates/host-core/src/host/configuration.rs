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
                compaction_model: None,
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
        t: &SessionRef,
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
                    .iter()
                    .find(|s| s.name().as_str() == b.name)
                    .cloned()
                    .ok_or_else(|| {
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

    pub async fn reload(
        self: &Arc<Self>,
        caller: &CallerContext,
        req: HostReloadRequest,
    ) -> Result<HostReloadResult, Fault> {
        let dir = self.configuration_directory.get().cloned().ok_or_else(|| {
            cfg_err(
                FaultKind::HostMethodUnavailable,
                "Host has no startup config directory",
            )
        })?;
        let prep = self.config_state().preparer.clone().ok_or_else(|| {
            cfg_err(
                FaultKind::HostMethodUnavailable,
                "Host has no resource preparer",
            )
        })?;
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
        let session_error = self.reconcile_missing_session_models_owned().await.err();
        let res = if session_error.is_some() || agents.iter().any(|a| !a.succeeded()) {
            HostReloadResult::PartiallyApplied {
                config_revision: rev,
                agents,
                session_error,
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
        let prepared = cand.hooks.dispatcher().and_then(|observers| {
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
        }
        let published = self.access.publish_network(cand.access_key, || {
            let mut st = self.config_state();
            debug_assert!(st.saving && st.snapshot.revision + 1 == rev);
            let ok = |n: &str| {
                (n == DIRECT_NETWORK || cand.config.network.contains_key(n))
                    && cand.resources.check_network(n).is_ok()
            };
            st.provider_network_overrides
                .retain(|p, n| cand.config.providers.contains_key(p) && ok(n));
            let _ = cand
                .resources
                .set_network_overrides(st.provider_network_overrides.clone());
            supervisor.activate(&generation)?;
            if let Some(processes) = cand.pending_processes {
                processes.published();
            }
            let snap = Arc::new(PublishedConfiguration {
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
                .include(snap.config.credential_environment_names());
            Ok(std::mem::replace(&mut st.snapshot, snap))
        });
        match published {
            Ok(old) => {
                supervisor.retire(crate::extensions::GenerationId(old.revision));
                drop(old);
                self.changed.notify_waiters();
                Ok(())
            }
            Err(f) => {
                supervisor.retire(id);
                self.finish_cfg_failure(op, f.clone(), None, true);
                Err(f)
            }
        }
    }
}
