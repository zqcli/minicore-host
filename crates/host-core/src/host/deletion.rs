use super::*;
use tracing::instrument::WithSubscriber;

fn err(kind: FaultKind, msg: impl Into<String>) -> Fault {
    Fault::new(kind, msg)
}

impl Host {
    pub fn session_delete(
        &self,
        c: &CallerContext,
        req: SessionDeleteRequest,
    ) -> Result<SessionDeleteReceipt, Fault> {
        let (aid, sid) = (
            self.session(c, &req.target)?.agent_id(),
            req.target.session_id.clone(),
        );
        let receipt = self.agent(c, &aid)?.delete_session(c, &sid, req)?;
        self.ensure_retirement_watch();
        Ok(receipt)
    }

    pub fn agent_delete(
        self: &Arc<Self>,
        c: &CallerContext,
        req: AgentDeleteRequest,
    ) -> Result<AgentDeleteReceipt, Fault> {
        self.check_host(&req.target.host_id)?;
        req.validate()
            .map_err(|e| err(FaultKind::AgentDeleteInvalid, e.to_string()))?;
        let rt = tokio::runtime::Handle::try_current().map_err(|_| {
            err(
                FaultKind::HostLifecycleUnavailable,
                "deletion requires live Tokio runtime",
            )
        })?;
        let aid = req.target.agent_id.clone();
        let mut removed = Vec::new();
        let (receipt, diags) = self.access.accept_execution(c, || {
            let gate = self.coordinate();
            gate.ensure_removable(&aid)?;
            let agent = {
                let s = self.lock_state();
                if !matches!(
                    s.lifecycle,
                    HostLifecycle::Running | HostLifecycle::Draining
                ) {
                    return Err(err(
                        FaultKind::HostLifecycleUnavailable,
                        "Host cannot accept deletion during retirement",
                    ));
                }
                if let Some(f) = s.load_failures.get(&aid) {
                    return Err(f.clone());
                }
                s.agents.get(&aid).cloned().ok_or_else(|| {
                    err(
                        FaultKind::HostAgentNotFound,
                        "Agent does not belong to Host",
                    )
                })?
            };
            let (children, diags) =
                agent.claim_agent_delete_owned(&req.scope, &req.operation_id, &mut removed)?;
            let accepted = AgentDeleteAccepted {
                lifecycle: AgentDeleteLifecycle::Retiring,
                scope: req.scope.clone(),
            };
            let receipt = AgentDeleteReceipt {
                host_id: self.id.clone(),
                host_incarnation: self.incarnation.clone(),
                agent_id: aid.clone(),
                operation_id: req.operation_id.clone(),
                result: accepted,
            };
            let (owner, task_id, op) = (Arc::clone(self), aid.clone(), req.operation_id);
            let mut s = self.lock_state();
            s.deleting += 1;
            let task = rt.spawn(
                async move {
                    let deleted = children.iter().map(|s| s.id.clone()).collect();
                    agent.delete_agent_owned(req.scope, children, op).await;
                    if agent.retired_mode_owned().is_some() {
                        owner.anonymize_deleted_agent_usage(&deleted).await;
                    }
                    owner.remove_retired_agents_owned();
                    {
                        let mut s = owner.lock_state();
                        s.deleting -= 1;
                        s.delete_tasks.remove(&task_id);
                    }
                    owner.changed.notify_waiters();
                    owner.publish_host_state_owned();
                }
                .with_current_subscriber(),
            );
            s.delete_tasks.insert(aid, task);
            Ok((receipt, diags))
        })?;
        for (session, dropped) in removed {
            session.settle_dropped_owned(dropped);
        }
        crate::diagnostics::emit(diags);
        Ok(receipt)
    }
}
