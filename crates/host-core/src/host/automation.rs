//! Automation connections belong to one published generation. The direct owners
//! repeat admission under their own locks when they read or accept work.
use super::*;
use crate::control::{AutomationPolicy, forbidden};
use crate::extensions::ExtensionInstance;

impl Host {
    pub(super) fn automation_agent(&self, id: &AgentId) -> Option<Arc<AgentOwner>> {
        let agent = self.lock_state().agents.get(id).cloned()?;
        agent.automation_eligible().then_some(agent)
    }

    pub(super) fn activate_automation_extensions(&self) {
        if self.lock_state().lifecycle != HostLifecycle::Running {
            return;
        }
        let snapshot = self.configuration.snapshot();
        let (Some(generation), Some(dispatcher), Some(extensions)) = (
            &snapshot.generation,
            &snapshot.automation_dispatcher,
            &snapshot.extensions,
        ) else {
            return;
        };
        let generation = generation.id().0;
        for (id, instance, grant) in extensions.automation_instances() {
            let policy = Arc::new(AutomationPolicy::from_grant(id.clone(), &grant));
            let instance_id = instance.instance_id();
            let activate = || {
                if grant
                    .agents
                    .iter()
                    .any(|agent| self.automation_agent(agent).is_none())
                {
                    return Err(forbidden("automation Agent is no longer available"));
                }
                // Rechecks Running and generation under the publication/admission lock.
                let handle = self
                    .access
                    .connect_automation(policy, generation, instance_id)?;
                let params = serde_json::json!({
                    "host_id": self.id,
                    "host_incarnation": self.incarnation,
                    "automation": {
                        "id": id,
                        "agents": grant.agents,
                        "permissions": {
                            "allow_steer": grant.allow_steer,
                            "allow_delegate": grant.allow_delegate,
                            "allow_root_delegate": grant.allow_root_delegate,
                            "allow_message_events": grant.allow_message_events,
                            "allow_output_events": grant.allow_output_events,
                        }
                    }
                });
                instance.activate_automation(
                    self.self_weak.clone(),
                    handle,
                    dispatcher.clone(),
                    params,
                )
            };
            if let Err(fault) = activate() {
                self.access
                    .revoke_automation_instance(generation, instance_id);
                self.automation_failure_record(&id, generation, &fault)
                    .emit();
            }
        }
    }

    pub(super) fn check_agent_host(
        &self,
        c: &CallerContext,
        host_id: &HostId,
    ) -> Result<(), Fault> {
        if c.is_automation() && host_id != &self.id {
            return Err(forbidden("Agent is not accessible to this automation"));
        }
        self.check_host(host_id)
    }

    pub(crate) fn agent_allowed(
        &self,
        c: &CallerContext,
        method: AutomationMethod,
        id: &AgentId,
    ) -> Result<Arc<AgentOwner>, Fault> {
        let Some(policy) = c.automation_policy() else {
            return self.agent(c, id);
        };
        self.access.read_allowed(c, method, || {
            if policy.allows_agent(id)
                && let Some(agent) = self.automation_agent(id)
            {
                return Ok(agent);
            }
            Err(forbidden("Agent is not accessible to this automation"))
        })
    }

    pub(crate) fn session_allowed(
        &self,
        c: &CallerContext,
        method: AutomationMethod,
        target: &SessionTarget,
    ) -> Result<Arc<SessionController>, Fault> {
        let Some(policy) = c.automation_policy() else {
            return self.session(c, target);
        };
        self.access.read_allowed(c, method, || {
            self.lookup_session(&target.session_id)
                .ok()
                .filter(|session| {
                    session.is_automation_visible_for(policy)
                        && self
                            .automation_agent(&session.published_agent_id())
                            .is_some()
                })
                .ok_or_else(|| forbidden("Session is not accessible to this automation"))
        })
    }
}
