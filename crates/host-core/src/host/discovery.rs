use super::*;
use crate::{
    AgentDetails, AgentListPage, AgentListRequest, AgentSummary, HostCapabilities, HostFacilities,
    HostResourceSummary, SessionListPage, SessionListRequest, SessionSummary,
};

impl Host {
    pub fn extensions(&self, caller: &CallerContext) -> Result<HostExtensionsSnapshot, Fault> {
        let snapshot = self
            .access
            .read(caller, || Ok(self.configuration.snapshot()))?;
        let resources = ConfigurationOwner::resources(&snapshot)?;
        Ok(HostExtensionsSnapshot {
            host_incarnation: self.incarnation.clone(),
            config_revision: snapshot.revision,
            packages: resources.extension_packages(),
        })
    }
    pub(crate) fn agent_summary(
        &self,
        c: &CallerContext,
        t: &AgentRef,
    ) -> Result<AgentSummary, Fault> {
        self.check_host(&t.host_id)?;
        self.agent(c, &t.agent_id)?.summary(c)
    }
    pub fn agent_details(&self, c: &CallerContext, t: &AgentRef) -> Result<AgentDetails, Fault> {
        self.check_agent_host(c, &t.host_id)?;
        let a = self.agent_allowed(c, AutomationMethod::AgentGet, &t.agent_id)?;
        Ok(AgentDetails {
            info: a.info(c)?,
            sessions: a
                .session_page(
                    c,
                    &SessionListRequest::default(),
                    AutomationMethod::AgentGet,
                )?
                .items,
        })
    }
    pub(super) fn discovery_info(
        &self,
    ) -> (
        String,
        HostCapabilities,
        HostResourceSummary,
        HostFacilities,
    ) {
        let storage_open = self
            .store
            .lock()
            .expect("Host store mutex poisoned")
            .is_some();
        let remote_authentication = self.access.require_network_enabled().is_ok();
        let cfg = self.config_state();
        let cur = &cfg.snapshot;
        let mut storage_modes = vec![StorageMode::Memory];
        if storage_open {
            storage_modes.push(StorageMode::Persistent);
        }
        let caps = HostCapabilities {
            storage_modes,
            configuration_reload: self.can_reload_directory(&cfg),
        };
        let res = HostResourceSummary {
            config_revision: cur.revision,
            providers: cur.config.providers.len(),
            models: cur.config.models.len(),
            networks: cur.config.network.len(),
            tools: cur.tools.len(),
            default_model: cur.config.default_model.clone(),
            default_network: cur.config.effective_default_network().to_owned(),
        };
        let fac = HostFacilities {
            storage_open,
            execution_resources: cur.resources.is_some(),
            remote_authentication,
        };
        (cur.config.name.clone(), caps, res, fac)
    }
    pub fn list_agents(
        &self,
        c: &CallerContext,
        req: &AgentListRequest,
    ) -> Result<AgentListPage, Fault> {
        crate::discovery::validate_list_limit(req.limit)?;
        use std::ops::Bound::{Excluded, Unbounded};
        let agents: Vec<_> = self.access.read(c, || {
            let start = req.cursor.as_ref().map_or(Unbounded, Excluded);
            Ok(self
                .lock_state()
                .agents
                .range((start, Unbounded))
                .take(req.limit.unwrap_or(usize::MAX).saturating_add(1))
                .map(|(_, agent)| agent.clone())
                .collect())
        })?;
        let take = req.limit.unwrap_or(agents.len()).min(agents.len());
        let next_cursor = (take < agents.len()).then(|| agents[take - 1].id.clone());
        let mut sessions = self.group_sessions(
            agents[..take]
                .iter()
                .map(|a| (a.id.clone(), Vec::new()))
                .collect(),
        );
        let items = agents
            .into_iter()
            .take(take)
            .map(|a| {
                let sessions = sessions.remove(&a.id).expect("group for requested Agent");
                a.summary_with_sessions(c, sessions)
            })
            .collect::<Result<_, _>>()?;
        Ok(AgentListPage { items, next_cursor })
    }
    pub fn agents(&self, c: &CallerContext) -> Result<Vec<AgentSummary>, Fault> {
        Ok(self.list_agents(c, &AgentListRequest::default())?.items)
    }
    pub fn agent_infos(&self, c: &CallerContext) -> Result<Vec<crate::AgentInfo>, Fault> {
        let agents: Vec<_> = self.access.read(c, || {
            Ok(self.lock_state().agents.values().cloned().collect())
        })?;
        let mut items = Vec::with_capacity(agents.len());
        for a in agents {
            if !a.enabled.load(std::sync::atomic::Ordering::Acquire) {
                continue;
            }
            let i = a.info(c)?;
            if i.lifecycle == AgentLifecycle::Active && i.deletion.is_none() {
                items.push(i);
            }
        }
        Ok(items)
    }
    pub(crate) fn session_summary(
        &self,
        c: &CallerContext,
        t: &SessionRef,
    ) -> Result<Option<SessionSummary>, Fault> {
        Ok(self
            .session(c, &t.into())?
            .summary_for(c, AutomationMethod::SessionList)?
            .filter(|s| s.agent_id == t.agent_id))
    }
    pub fn list_sessions(
        &self,
        c: &CallerContext,
        t: &AgentRef,
        req: &SessionListRequest,
    ) -> Result<SessionListPage, Fault> {
        self.check_agent_host(c, &t.host_id)?;
        self.agent_allowed(c, AutomationMethod::SessionList, &t.agent_id)?
            .session_page(c, req, AutomationMethod::SessionList)
    }
    pub fn sessions(&self, c: &CallerContext, t: &AgentRef) -> Result<Vec<SessionSummary>, Fault> {
        Ok(self
            .list_sessions(c, t, &SessionListRequest::default())?
            .items)
    }
}
