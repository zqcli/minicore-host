use super::{CallerContext, ConnectionHandle, ConnectionRegistry, RegistryState};
use crate::SessionStateData;
use crate::config::{AutomationGrant, MAX_AUTOMATION_EXTENSIONS};
use crate::extensions::ExtensionInstanceId;
use minicore_host_protocol::{
    AgentId, DelegationAssociation, DelegationSnapshot, EventCategory, ExtensionId, Fault,
    FaultKind, SessionRef,
};
use std::{collections::BTreeSet, sync::Arc};

pub(crate) struct AutomationPolicy {
    pub id: ExtensionId,
    pub agents: BTreeSet<AgentId>,
    pub allow_steer: bool,
    pub allow_delegate: bool,
    pub allow_root_delegate: bool,
    pub allow_message_events: bool,
    pub allow_output_events: bool,
}

impl AutomationPolicy {
    pub(crate) fn from_grant(id: ExtensionId, grant: &AutomationGrant) -> Self {
        Self {
            id,
            agents: grant.agents.iter().cloned().collect(),
            allow_steer: grant.allow_steer,
            allow_delegate: grant.allow_delegate,
            allow_root_delegate: grant.allow_root_delegate,
            allow_message_events: grant.allow_message_events,
            allow_output_events: grant.allow_output_events,
        }
    }
    pub(crate) fn allows_agent(&self, agent_id: &AgentId) -> bool {
        self.agents.contains(agent_id)
    }
    // Use the recorded endpoints even after a Session is rebound or reclaimed.
    pub(crate) fn allows_session_ref(&self, session: &SessionRef) -> bool {
        self.allows_agent(&session.agent_id)
    }
    pub(crate) fn allows_delegation(&self, snapshot: &DelegationSnapshot) -> bool {
        self.allows_session_ref(&snapshot.target)
            && snapshot
                .caller
                .as_ref()
                .is_none_or(|c| self.allows_session_ref(c))
    }
    pub(crate) fn allows_association(&self, association: &DelegationAssociation) -> bool {
        self.allows_session_ref(&association.child) && self.allows_session_ref(&association.parent)
    }
    pub(crate) fn project_delegation_option(&self, value: &mut Option<Box<DelegationAssociation>>) {
        if value.as_ref().is_some_and(|a| !self.allows_association(a)) {
            *value = None;
        }
    }
    pub(crate) fn project_associations(&self, values: &mut Vec<DelegationAssociation>) {
        values.retain(|a| self.allows_association(a));
    }
    pub(crate) fn project_session_state(&self, data: &mut SessionStateData) {
        self.project_delegation_option(&mut data.delegation);
    }
    pub(crate) fn allows_category(&self, cat: EventCategory) -> bool {
        match cat {
            EventCategory::State | EventCategory::Completion => true,
            EventCategory::Message => self.allow_message_events,
            EventCategory::Output => self.allow_output_events,
            EventCategory::Interaction => false,
        }
    }
}

/// Positive method list. Direct owners still check the target and operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AutomationMethod {
    AgentGet,
    SessionList,
    SessionGet,
    SessionState,
    SessionDelegations,
    TurnDelegate,
    SessionDelegate,
    SessionContext,
    SessionHistoryRead,
    TurnResult,
    SessionCreate,
    MessageSend,
    TurnCancel,
    SessionClose,
    EventsSubscribe,
    EventsUnsubscribe,
}

pub(crate) fn forbidden(msg: impl Into<String>) -> Fault {
    Fault::new(FaultKind::HostAccessForbidden, msg)
}

pub(super) struct AutomationIdentity {
    pub policy: Arc<AutomationPolicy>,
    pub generation: u64,
    pub instance: ExtensionInstanceId,
}

impl ConnectionRegistry {
    pub(crate) fn connect_automation(
        self: &Arc<Self>,
        policy: Arc<AutomationPolicy>,
        generation: u64,
        instance: ExtensionInstanceId,
    ) -> Result<ConnectionHandle, Fault> {
        let state = self.state.lock().expect("connection mutex poisoned");
        self.ensure_business_owned()?;
        // A delayed startup must not recreate authority after reload revoked it.
        if self.host.get().is_some()
            && self.configuration.upgrade().is_none_or(|owner| {
                owner
                    .snapshot()
                    .generation
                    .as_ref()
                    .is_none_or(|g| g.id().0 != generation)
            })
        {
            return Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "automation generation is no longer current",
            ));
        }
        let active = state
            .connections
            .values()
            .filter_map(|c| c.upgrade())
            .filter(|c| c.automation.is_some())
            .count();
        if active >= MAX_AUTOMATION_EXTENSIONS {
            return Err(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "automation connection limit reached",
            ));
        }
        self.open_connection(
            state,
            false,
            Some(AutomationIdentity {
                policy,
                generation,
                instance,
            }),
        )
    }

    pub(super) fn revoke_automation_matching_locked(
        &self,
        state: &mut RegistryState,
        predicate: impl Fn(&AutomationIdentity) -> bool,
    ) {
        state.connections.retain(|_, stored| {
            let Some(identity) = stored.upgrade() else {
                return false;
            };
            if !identity.automation.as_ref().is_some_and(&predicate) {
                return true;
            }
            identity.validity.send_replace(false);
            self.observation.close_connection(identity.number);
            false
        });
    }
    pub(crate) fn revoke_automation_instance(
        &self,
        generation: u64,
        instance: ExtensionInstanceId,
    ) {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        self.revoke_automation_matching_locked(&mut state, |a| {
            a.generation == generation && a.instance == instance
        });
    }
    pub(crate) fn revoke_all_automation(&self) {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        self.revoke_automation_matching_locked(&mut state, |_| true);
    }

    fn allowed<T>(
        &self,
        caller: &CallerContext,
        _method: AutomationMethod,
        write: bool,
        action: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let state = self.state.lock().expect("connection mutex poisoned");
        if caller.is_automation() {
            self.check_live(&state, caller)?;
        } else {
            self.check(&state, caller, write)?;
        }
        action()
    }
    pub(crate) fn read_allowed<T>(
        &self,
        caller: &CallerContext,
        method: AutomationMethod,
        action: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        self.allowed(caller, method, false, action)
    }
    pub(crate) fn accept_business_allowed<T>(
        &self,
        caller: &CallerContext,
        method: AutomationMethod,
        action: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        self.allowed(caller, method, true, || {
            self.ensure_business_owned()?;
            action()
        })
    }
    pub(crate) fn accept_execution_allowed<T>(
        &self,
        caller: &CallerContext,
        method: AutomationMethod,
        action: impl FnOnce() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        self.allowed(caller, method, true, || {
            self.ensure_execution_owned()?;
            action()
        })
    }
}
