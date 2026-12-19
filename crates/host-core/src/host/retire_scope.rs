use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

struct ScopeReservation {
    owner: Arc<Host>,
    root: SessionId,
    fenced: Vec<Arc<SessionController>>,
}
impl Drop for ScopeReservation {
    fn drop(&mut self) {
        for session in &self.fenced {
            session.end_team_retire();
        }
        self.owner
            .coordinate()
            .rebind_reservations
            .remove(&self.root);
        self.owner.changed.notify_waiters();
    }
}

impl Host {
    pub async fn team_retire_scope(
        &self,
        caller: &CallerContext,
        request: TeamRetireScopeRequest,
    ) -> Result<TeamRetireScopeReceipt, Fault> {
        let id = request.target.session_id;
        let (mut guard, resources, root) = self.access.accept_business(caller, || {
            let mut gate = self.coordinate();
            let owner = self.access.host_owned()?;
            let resources = self.configuration.current()?;
            let root = self.lookup_session(&id)?;
            root.check_binding_owned(request.binding)?;
            if self.config_state().saving || !gate.rebind_reservations.insert(id.clone()) {
                return Err(Fault::new(
                    FaultKind::SessionBusy,
                    "Session binding or scope is changing",
                ));
            }
            Ok((
                ScopeReservation {
                    owner,
                    root: id.clone(),
                    fenced: Vec::new(),
                },
                resources,
                root,
            ))
        })?;
        let team = resources.team_manager().ok_or_else(|| {
            Fault::new(
                FaultKind::HostMethodUnavailable,
                "Team management is unavailable",
            )
        })?;
        root.begin_root_team_retire()?;
        guard.fenced.push(root);
        let plan = team.begin_retire_scope(&id, request.drain_handoffs)?;
        for member in plan.member_ids() {
            let session = self.lookup_session(&member)?;
            session.begin_team_retire()?;
            guard.fenced.push(session);
        }
        tokio::spawn(async move {
            let result = plan.execute(&team).await?;
            if result.retired {
                for session in &guard.fenced {
                    session.clear_team_slot_and_hook();
                    let _ =
                        catch_unwind(AssertUnwindSafe(|| resources.clear_team_tail(&session.id)));
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        resources.invalidate_session_prefix(&session.id)
                    }));
                }
            }
            Ok(TeamRetireScopeReceipt {
                host_id: guard.owner.id.clone(),
                host_incarnation: guard.owner.incarnation.clone(),
                session_id: id,
                operation_id: request.operation_id,
                result,
            })
        })
        .await
        .map_err(|_| {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "Team retirement worker terminated",
            )
        })?
    }
}
