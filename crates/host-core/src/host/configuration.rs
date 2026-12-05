//! Host-owned publication of completely prepared configuration candidates.
use super::*;
use crate::configuration::{
    DIRECT_NETWORK, HostConfigSnapshot, HostReloadResult, ModelDescription, NetworkDescription,
    ProviderDescription, PublishedConfiguration,
};
use crate::persistence::disk;
use minicore_host_runtime::tools::ToolSpec;
use tokio::sync::oneshot;

impl Host {
    pub fn config_get(&self, caller: &CallerContext) -> Result<HostConfigSnapshot, Fault> {
        self.access.read(caller, || {
            let current = self.configuration.snapshot();
            Ok(HostConfigSnapshot {
                config: HostConfig {
                    inline_secrets: Default::default(),
                    ..current.config.clone()
                },
                config_revision: current.revision,
            })
        })
    }
    /// Configured providers, in lexical order. No credentials or clients.
    pub fn provider_list(&self, caller: &CallerContext) -> Result<Vec<ProviderDescription>, Fault> {
        self.access.read(caller, || {
            let state = self
                .configuration
                .state
                .lock()
                .expect("Host configuration mutex poisoned");
            Ok(state
                .snapshot
                .config
                .provider_descriptions(&state.provider_network_overrides))
        })
    }
    /// Complete references, in lexical order. No credentials or clients.
    pub fn model_list(&self, caller: &CallerContext) -> Result<Vec<ModelDescription>, Fault> {
        self.access.read(caller, || {
            let current = self.configuration.snapshot();
            let mut models: Vec<_> = current
                .config
                .models
                .iter()
                .map(|model| current.config.model_description(model))
                .collect();
            models.sort_by(|a, b| a.model.cmp(&b.model));
            Ok(models)
        })
    }
    /// Built-in `"direct"` followed by configured outbound network profiles in
    /// lexical order, reporting sanitized fields and live readiness.
    pub fn network_list(&self, caller: &CallerContext) -> Result<Vec<NetworkDescription>, Fault> {
        self.access.read(caller, || {
            let state = self
                .configuration
                .state
                .lock()
                .expect("Host configuration mutex poisoned");
            let current = &state.snapshot;
            let default_net = current.config.effective_default_network();
            let check = |name: &str| match current.resources.as_ref() {
                Some(resources) => match resources.check_network(name) {
                    Ok(()) => (true, None),
                    Err(fault) => (false, Some(fault.message().to_owned())),
                },
                None => (false, Some("Host execution resources were retired".into())),
            };
            let (direct_ok, direct_reason) = check(DIRECT_NETWORK);
            let mut entries = Vec::with_capacity(1 + current.config.network.len());
            entries.push(NetworkDescription {
                name: DIRECT_NETWORK.to_owned(),
                description: None,
                is_default: default_net == DIRECT_NETWORK,
                proxy: None,
                no_proxy: None,
                has_ca_cert: false,
                connect_timeout_ms: None,
                available: direct_ok,
                unavailable_reason: direct_reason,
            });
            for (name, profile) in &current.config.network {
                let (available, unavailable_reason) = check(name);
                entries.push(NetworkDescription {
                    name: name.clone(),
                    description: profile.description.clone(),
                    is_default: default_net == name,
                    proxy: profile.proxy.clone(),
                    no_proxy: profile.no_proxy.clone(),
                    has_ca_cert: profile.ca_cert_file.is_some(),
                    connect_timeout_ms: profile.connect_timeout_ms,
                    available,
                    unavailable_reason,
                });
            }
            Ok(entries)
        })
    }
    /// Set or clear a runtime outbound network override for one provider
    /// (affecting all models under that provider) or all configured providers
    /// (`provider: None`).
    pub fn network_select(
        &self,
        caller: &CallerContext,
        request: NetworkSelectRequest,
    ) -> Result<NetworkSelectResult, Fault> {
        let result = self.access.accept_business(caller, || {
            let host = self.state.lock().expect("Host mutex poisoned");
            if host.lifecycle != HostLifecycle::Running {
                return Err(Fault::new(
                    FaultKind::HostLifecycleUnavailable,
                    "Host network cannot change during shutdown",
                ));
            }
            let mut state = self
                .configuration
                .state
                .lock()
                .expect("Host configuration mutex poisoned");
            let current = Arc::clone(&state.snapshot);
            let resources = current.resources.as_ref().ok_or_else(|| {
                Fault::new(
                    FaultKind::HostLifecycleUnavailable,
                    "Host execution resources were retired",
                )
            })?;
            if let Some(provider) = &request.provider
                && !current.config.providers.contains_key(provider)
            {
                return Err(Fault::new(
                    FaultKind::HostConfigInvalid,
                    format!("provider {provider:?} is not configured"),
                ));
            }
            if let Some(network) = &request.network {
                if network != DIRECT_NETWORK && !current.config.network.contains_key(network) {
                    return Err(Fault::new(
                        FaultKind::HostConfigInvalid,
                        format!("network profile {network:?} is not configured"),
                    ));
                }
                resources.check_network(network)?;
            }
            let mut next_providers = state.provider_network_overrides.clone();
            match (&request.provider, &request.network) {
                (Some(provider), Some(network)) => {
                    next_providers.insert(provider.clone(), network.clone());
                }
                (Some(provider), None) => {
                    next_providers.remove(provider);
                }
                (None, Some(network)) => {
                    for provider in current.config.providers.keys() {
                        next_providers.insert(provider.clone(), network.clone());
                    }
                }
                (None, None) => {
                    next_providers.clear();
                }
            }
            resources.set_network_overrides(next_providers.clone())?;
            state.provider_network_overrides = next_providers;
            let (default_network, active_network, effective_network) =
                if let Some(provider) = &request.provider {
                    let default_net = current
                        .config
                        .effective_provider_network(&current.config.providers[provider])
                        .to_owned();
                    let active = state.provider_network_overrides.get(provider).cloned();
                    let effective = active.as_deref().unwrap_or(&default_net).to_owned();
                    (default_net, active, effective)
                } else {
                    let default_net = current.config.effective_default_network().to_owned();
                    let active = request.network.clone();
                    let effective = active.as_deref().unwrap_or(&default_net).to_owned();
                    (default_net, active, effective)
                };
            Ok(NetworkSelectResult {
                provider: request.provider,
                active_network,
                default_network,
                effective_network,
            })
        })?;
        self.network_selected_record(&result).emit();
        Ok(result)
    }
    /// The actual available declarations, in lexical tool-name order.
    pub fn tool_list(&self, caller: &CallerContext) -> Result<Vec<ToolSpec>, Fault> {
        self.access
            .read(caller, || Ok(self.configuration.snapshot().tools.clone()))
    }

    /// Filter against the direct owner's committed selection. Missing selected
    /// resources remain an explicit fault rather than silently disappearing.
    pub fn tool_list_for_agent(
        &self,
        caller: &CallerContext,
        target: &AgentRef,
    ) -> Result<Vec<ToolSpec>, Fault> {
        let selected = self
            .agent_info(caller, target)?
            .config
            .session_defaults
            .tools;
        self.selected_tool_specs(caller, &selected)
    }
    pub fn tool_list_for_session(
        &self,
        caller: &CallerContext,
        target: &SessionRef,
    ) -> Result<Vec<ToolSpec>, Fault> {
        let selected = self.session_info(caller, target)?.config.tools;
        self.selected_tool_specs(caller, &selected)
    }
    fn selected_tool_specs(
        &self,
        caller: &CallerContext,
        selected: &[ToolBinding],
    ) -> Result<Vec<ToolSpec>, Fault> {
        let available = self.tool_list(caller)?;
        let mut result = Vec::new();
        for selection in selected {
            let spec = available
                .iter()
                .find(|spec| spec.name().as_str() == selection.name)
                .ok_or_else(|| {
                    Fault::new(
                        FaultKind::SessionResourceMissing,
                        format!("selected tool {} is not configured", selection.name),
                    )
                })?;
            result.push(spec.clone());
        }
        result.sort_by(|a, b| a.name().cmp(b.name()));
        Ok(result)
    }

    /// Accept a reread of the startup-bound directory. The accepted Host work
    /// owns parsing, preparation, per-owner saves and cleanup after disconnect.
    pub fn reload(
        self: &Arc<Self>,
        caller: &CallerContext,
        request: HostReloadRequest,
    ) -> Result<HostReloadReceipt, Fault> {
        let runtime = reload_runtime()?;
        let directory = self.configuration_directory.get().cloned().ok_or_else(|| {
            Fault::new(
                FaultKind::HostMethodUnavailable,
                "Host has no startup-bound configuration directory",
            )
        })?;
        let preparer = self
            .configuration
            .state
            .lock()
            .expect("Host configuration mutex poisoned")
            .preparer
            .clone()
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::HostMethodUnavailable,
                    "Host has no configured application resource preparer",
                )
            })?;
        let (result, index) = self.claim_configuration(
            caller,
            request.expected_revision,
            None,
            Some(request.operation_id.clone()),
            true,
        )?;
        let receipt = self.reload_receipt(request.operation_id.clone(), result);
        self.reload_started_record(Some(&request.operation_id), request.expected_revision)
            .emit();
        let owner = Arc::clone(self);
        let store = self.store();
        runtime.spawn(async move {
            let work = async {
                let loaded = super::configuration_directory::read_directory(directory).await?;
                let prepared = preparer.prepare(loaded.host.clone()).await?;
                if prepared.config != loaded.host {
                    return Err(crate::configuration::invalid(
                        "resource preparation changed directory configuration values",
                    ));
                }
                super::configuration_directory::validate_agents(&prepared, &loaded.agents).await?;
                let existing = owner.configured_agents_owned()?;
                Self::validate_directory_sources(&loaded.agents, &existing)?;
                Ok((loaded, prepared, existing))
            }
            .await;
            drop(preparer);
            let (loaded, prepared, existing) = match work {
                Ok(work) => work,
                Err(fault) => {
                    owner.finish_configuration_failure(index.as_ref(), fault, None, false);
                    return;
                }
            };
            let fields = owner
                .configuration
                .snapshot()
                .config
                .restart_changes(&loaded.host);
            if !fields.is_empty() {
                drop(prepared);
                let restart_record = owner.reload_restart_required_record(
                    Some(&request.operation_id),
                    request.expected_revision,
                    &fields,
                );
                let mut state = owner
                    .configuration
                    .state
                    .lock()
                    .expect("Host configuration mutex poisoned");
                state.saving = false;
                update_reload(
                    &mut state,
                    index.as_ref(),
                    HostReloadResult::RestartRequired {
                        config_revision: request.expected_revision,
                        fields,
                    },
                );
                drop(state);
                restart_record.emit();
                owner.changed.notify_waiters();
                return;
            }
            let revision = request.expected_revision + 1;
            if owner
                .publish_configuration(prepared, revision, store, index.as_ref())
                .await
                .is_err()
            {
                return;
            }
            let agents = owner
                .apply_directory_agents(loaded.agents, existing, &request.operation_id)
                .await;
            let session_error = owner.reconcile_missing_session_models_owned().await.err();
            let result = if session_error.is_some() || agents.iter().any(|agent| !agent.succeeded())
            {
                HostReloadResult::PartiallyApplied {
                    config_revision: revision,
                    agents,
                    session_error,
                }
            } else {
                HostReloadResult::Applied {
                    config_revision: revision,
                    agents,
                }
            };
            owner.finish_configuration(index.as_ref(), result);
        });
        Ok(receipt)
    }

    /// Low-level embedding convenience for an already prepared candidate.
    /// Canonical clients use reload with their own operation_id. Both paths
    /// share the same reservation, necessary save and publication boundary.
    pub async fn reload_configuration(
        self: &Arc<Self>,
        caller: &CallerContext,
        expected_revision: ConfigRevision,
        candidate: PreparedHostConfiguration,
    ) -> Result<HostReloadResult, Fault> {
        if self.configuration_directory.get().is_some() {
            return Err(Fault::new(
                FaultKind::HostMethodUnavailable,
                "directory-bound Hosts reload their files through host.reload",
            ));
        }
        let runtime = reload_runtime()?;
        let (result, _) = self.claim_configuration(
            caller,
            expected_revision,
            Some(&candidate.config),
            None,
            false,
        )?;
        if let HostReloadResult::RestartRequired {
            config_revision,
            ref fields,
        } = result
        {
            self.reload_restart_required_record(None, config_revision, fields)
                .emit();
            return Ok(result);
        }
        let (sender, receiver) = oneshot::channel();
        let owner = Arc::clone(self);
        let store = self.store();
        runtime.spawn(async move {
            let result = async {
                let revision = expected_revision + 1;
                owner
                    .publish_configuration(candidate, revision, store, None)
                    .await?;
                let result = match owner.reconcile_missing_session_models_owned().await {
                    Ok(()) => HostReloadResult::Applied {
                        config_revision: revision,
                        agents: Vec::new(),
                    },
                    Err(error) => HostReloadResult::PartiallyApplied {
                        config_revision: revision,
                        agents: Vec::new(),
                        session_error: Some(error),
                    },
                };
                owner.finish_configuration(None, result.clone());
                Ok(result)
            }
            .await;
            let _ = sender.send(result);
        });
        receiver.await.map_err(|_| {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "Host configuration owner ended without a result",
            )
        })?
    }

    fn reload_receipt(
        &self,
        operation_id: OperationId,
        result: HostReloadResult,
    ) -> HostReloadReceipt {
        HostReloadReceipt {
            kind: HostReloadKind::HostReload,
            host_id: self.id.clone(),
            host_incarnation: self.incarnation.clone(),
            operation_id,
            result,
        }
    }

    fn claim_configuration(
        &self,
        caller: &CallerContext,
        expected_revision: ConfigRevision,
        candidate: Option<&HostConfig>,
        operation: Option<OperationId>,
        preparing: bool,
    ) -> Result<(HostReloadResult, Option<ReloadIndex>), Fault> {
        self.access.accept_business(caller, || {
            let host = self.state.lock().expect("Host mutex poisoned");
            if host.lifecycle != HostLifecycle::Running {
                return Err(Fault::new(
                    FaultKind::HostLifecycleUnavailable,
                    "Host configuration cannot change during shutdown",
                ));
            }
            let mut state = self
                .configuration
                .state
                .lock()
                .expect("Host configuration mutex poisoned");
            if state.snapshot.revision != expected_revision
                || state.saving
                || state.save_fault.is_some()
            {
                return Err(Fault::new(
                    FaultKind::HostConfigConflict,
                    "Host configuration changed or has an unconfirmed save",
                ));
            }
            let fields = candidate
                .map(|candidate| state.snapshot.config.restart_changes(candidate))
                .unwrap_or_default();
            let result = if !fields.is_empty() {
                HostReloadResult::RestartRequired {
                    config_revision: expected_revision,
                    fields,
                }
            } else {
                expected_revision.checked_add(1).ok_or_else(|| {
                    Fault::new(
                        FaultKind::HostInternalUnexpected,
                        "Host configuration revision exhausted",
                    )
                })?;
                // The existing shutdown barrier covers preparation and cleanup
                // as well as I/O. No later writer may steal this reservation.
                state.saving = true;
                if preparing {
                    HostReloadResult::Preparing {
                        config_revision: expected_revision,
                    }
                } else {
                    HostReloadResult::Applying {
                        config_revision: expected_revision,
                    }
                }
            };
            let index = operation.map(|operation| {
                let records = state.reloads.entry(operation.clone()).or_default();
                let index = records.len();
                records.push(self.reload_receipt(operation.clone(), result.clone()));
                (operation, index)
            });
            Ok((result, index))
        })
    }

    fn finish_configuration(&self, index: Option<&ReloadIndex>, result: HostReloadResult) {
        let record = self.reload_settled_record(index.map(|(op, _)| op), &result);
        let mut state = self
            .configuration
            .state
            .lock()
            .expect("Host configuration mutex poisoned");
        update_reload(&mut state, index, result);
        state.saving = false;
        drop(state);
        crate::diagnostics::emit(record);
        self.changed.notify_waiters();
    }

    fn finish_configuration_failure(
        &self,
        index: Option<&ReloadIndex>,
        fault: Fault,
        candidate: Option<PreparedHostConfiguration>,
        save_failed: bool,
    ) {
        let mut state = self
            .configuration
            .state
            .lock()
            .expect("Host configuration mutex poisoned");
        state.saving = false;
        if save_failed {
            // A failed save may have reached disk before sync. Keep its fact
            // and original candidate; do not claim a confirmed save or stopped.
            state.save_fault = Some(fault.clone());
            state.failed_candidate = candidate;
        }
        let revision = state.snapshot.revision;
        let record =
            self.reload_failed_record(index.map(|(op, _)| op), revision, save_failed, &fault);
        let result = HostReloadResult::Failed {
            config_revision: revision,
            error: fault,
        };
        update_reload(&mut state, index, result);
        drop(state);
        record.emit();
        self.changed.notify_waiters();
    }

    async fn publish_configuration(
        self: &Arc<Self>,
        mut candidate: PreparedHostConfiguration,
        revision: ConfigRevision,
        store: Option<HostStore>,
        index: Option<&ReloadIndex>,
    ) -> Result<(), Fault> {
        // Reload never replaces the startup assembler. Release any redundant
        // candidate handle outside owner locks and before work is settled.
        drop(candidate.preparer.take());
        {
            let mut state = self
                .configuration
                .state
                .lock()
                .expect("Host configuration mutex poisoned");
            debug_assert!(state.saving && state.snapshot.revision + 1 == revision);
            let current = state.snapshot.revision;
            update_reload(
                &mut state,
                index,
                HostReloadResult::Applying {
                    config_revision: current,
                },
            );
        }
        #[cfg(test)]
        {
            let gate = self.configuration.save_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
        }
        let saved = if let Some(store) = store {
            let directory_bound = self.configuration_directory.get().is_some();
            let id = self.id.clone();
            let config = candidate.config.clone();
            disk(FaultKind::HostStorageUnavailable, move || {
                let record = if directory_bound {
                    HostRecord::file(id, &config, revision)?
                } else {
                    HostRecord::new(id, config, revision)
                };
                store.save_host(&record)
            })
            .await
            .map(|_| ())
        } else {
            Ok(())
        };
        if let Err(fault) = saved {
            self.finish_configuration_failure(index, fault.clone(), Some(candidate), true);
            return Err(fault);
        }
        // This is accepted Host work, not a new request or a forged internal
        // connection. Publication and key invalidation share the same boundary.
        let published = self.access.publish_network(candidate.access_key, || {
            let mut state = self
                .configuration
                .state
                .lock()
                .expect("Host configuration mutex poisoned");
            debug_assert!(state.saving && state.snapshot.revision + 1 == revision);
            let network_valid = |name: &str| {
                (name == DIRECT_NETWORK || candidate.config.network.contains_key(name))
                    && candidate.resources.check_network(name).is_ok()
            };
            state.provider_network_overrides.retain(|provider, name| {
                candidate.config.providers.contains_key(provider) && network_valid(name)
            });
            let _ = candidate
                .resources
                .set_network_overrides(state.provider_network_overrides.clone());
            let published = Arc::new(PublishedConfiguration {
                config: candidate.config,
                revision,
                tools: candidate.tools,
                directories: candidate.directories,
                resources: Some(candidate.resources),
            });
            // Only a successful publication tightens launch inheritance. Old
            // Turn bindings share this name-only policy, not the new resources.
            self.configuration
                .tool_environment
                .include(&published.config);
            let old = std::mem::replace(&mut state.snapshot, published);
            update_reload(
                &mut state,
                index,
                HostReloadResult::Applying {
                    config_revision: revision,
                },
            );
            Ok(old)
        });
        match published {
            // Real resource cleanup is outside all locks and precedes the
            // shutdown barrier's completion, even after caller wait is gone.
            Ok(old) => drop(old),
            Err(fault) => {
                self.finish_configuration_failure(index, fault.clone(), None, true);
                return Err(fault);
            }
        }
        self.changed.notify_waiters();
        Ok(())
    }
}

/// Locates one invocation within the configuration owner's existing facts.
/// Reusing an operation_id creates another entry, never an idempotent replay.
type ReloadIndex = (OperationId, usize);
fn update_reload(
    state: &mut crate::configuration::ConfigurationState,
    index: Option<&ReloadIndex>,
    result: HostReloadResult,
) {
    if let Some((operation, index)) = index {
        state.reloads.get_mut(operation).expect("accepted reload")[*index].result = result;
    }
}
fn reload_runtime() -> Result<tokio::runtime::Handle, Fault> {
    tokio::runtime::Handle::try_current().map_err(|_| {
        Fault::new(
            FaultKind::HostLifecycleUnavailable,
            "reload requires a live Tokio runtime",
        )
    })
}
