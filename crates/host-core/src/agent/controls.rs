use super::*;

impl AgentOwner {
    pub(super) fn enabled_receipt(
        &self,
        state: &AgentState,
        operation: Option<OperationId>,
        enabled: bool,
    ) -> Option<AgentEnabledReceipt> {
        operation.map(|operation_id| {
            if enabled {
                AgentEnabledReceipt::Start(AgentStartReceipt {
                    host_id: self.host_id.clone(),
                    host_incarnation: self.incarnation.clone(),
                    operation_id,
                    agent_id: self.id.clone(),
                    result: AgentStartResult {
                        lifecycle: AgentStartLifecycle::Active,
                    },
                })
            } else {
                AgentEnabledReceipt::Stop(AgentStopReceipt {
                    host_id: self.host_id.clone(),
                    host_incarnation: self.incarnation.clone(),
                    operation_id,
                    agent_id: self.id.clone(),
                    result: AgentStopResult {
                        lifecycle: match state.info.lifecycle {
                            AgentLifecycle::Stopped => AgentStopLifecycle::Stopped,
                            AgentLifecycle::Stopping => AgentStopLifecycle::Stopping,
                            _ => unreachable!("stop acceptance registered its lifecycle"),
                        },
                    },
                })
            }
        })
    }

    pub(crate) fn configuration_info_owned(&self) -> AgentInfo {
        self.lock_state().info.clone()
    }

    pub(crate) async fn apply_configuration_owned(
        self: &Arc<Self>,
        expected: ConfigRevision,
        name: String,
        config: AgentConfig,
        source: AgentConfigurationSource,
        op: &OperationId,
    ) -> Result<AgentInfo, Fault> {
        source
            .validate()
            .map_err(|e| Fault::new(FaultKind::AgentConfigInvalid, e.to_string()))?;
        let _io = self.lock_metadata_io().await;
        let (orig, next) = self.access.accept_internal_owned(|| {
            let s = self.lock_state();
            let force = s.info.lifecycle == AgentLifecycle::Stopping
                && s.host_shutdown_strategy == Some(HostShutdownStrategy::Force)
                && !s.resources_released
                && !s.deleting
                && !s.retirement_joining;
            if !force {
                Self::writable(&s)?;
            }
            if s.info.config_revision != expected
                || s.info.configuration_source.as_ref().map(|v| &v.key) != Some(&source.key)
            {
                return Err(Fault::new(
                    FaultKind::AgentConfigConflict,
                    "source or revision changed",
                ));
            }
            if s.info.name == name
                && s.info.config == config
                && s.info.configuration_source.as_ref() == Some(&source)
            {
                return Ok((s.info.clone(), None));
            }
            let rev = expected.checked_add(1).ok_or_else(|| {
                Fault::new(FaultKind::AgentInternalUnexpected, "revision exhausted")
            })?;
            Ok((
                s.info.clone(),
                Some(AgentInfo {
                    name,
                    config,
                    configuration_source: Some(source),
                    config_revision: rev,
                    ..s.info.clone()
                }),
            ))
        })?;
        let Some(next) = next else {
            return Ok(orig);
        };
        let pdef = self.persisted_default(&orig.default_session_id)?;
        self.commit_change(expected, next, pdef, Some(op), None)
            .await
    }
}
