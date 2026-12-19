use super::*;
use crate::{collaboration::TeamHostHandle, team::registry::MemberEntry};
use std::sync::Weak;

fn fixture(temporary: bool) -> (Arc<TeamManager>, Arc<TeamScope>, ChildDelegationSpec) {
    let new_session = || SessionRef {
        agent_id: AgentId::new().unwrap(),
        session_id: SessionId::new().unwrap(),
    };
    let root = new_session();
    let team = TeamManager::new();
    let (scope, spec) = team.install_idle_member(root, new_session(), temporary);
    (team, scope, spec)
}

impl TeamManager {
    pub(crate) fn install_idle_member(
        &self,
        root: SessionRef,
        child: SessionRef,
        temporary: bool,
    ) -> (Arc<TeamScope>, ChildDelegationSpec) {
        let spec = ChildDelegationSpec {
            host_id: HostId::new().unwrap(),
            host_incarnation: HostIncarnation::new().unwrap(),
            root: root.clone(),
            parent: root.clone(),
            child,
            member: "worker".into(),
            task_message_id: MessageId::new().unwrap(),
            origin: ToolCallRef {
                turn_id: TurnId::new().unwrap(),
                tool_call_id: minicore_host_runtime::ToolCallId::new("call-1").unwrap(),
            },
            temporary,
        };
        let handle = TeamHostHandle::new(
            Weak::new(),
            spec.host_id.clone(),
            spec.host_incarnation.clone(),
        );
        let scope = TeamScope::new(root.clone(), 2, 3, handle);
        let id = &spec.child.session_id;
        let mut entry = MemberEntry::new_active(spec.clone(), 1, false);
        entry.active_spec = None;
        scope.entries().insert(id.clone(), entry);
        let mut reg = self.registry();
        reg.roots.insert(root.session_id, scope.clone());
        reg.members.insert(id.clone(), Arc::downgrade(&scope));
        drop(reg);
        (scope, spec)
    }
}

#[tokio::test]
async fn retirement_revokes_persistent_reuse_without_closing_the_session() {
    let (team, scope, spec) = fixture(false);
    let id = &scope.root.session_id;
    assert_eq!(
        team.live_parent(&spec.child.session_id),
        Some(scope.root.clone())
    );
    assert_eq!(team.rebind_scope_blockers(id).unwrap().idle_persistent, 1);
    assert!(team.revoke_empty_scope(id).is_err());
    let plan = team.begin_retire_scope(id, false).unwrap();
    assert_eq!(
        plan.member_ids().collect::<Vec<_>>(),
        std::slice::from_ref(&spec.child.session_id)
    );
    assert_eq!(
        team.live_parent(&spec.child.session_id),
        Some(scope.root.clone())
    );
    assert!(team.rebind_scope_blockers(id).unwrap().cleanup);
    drop(plan);
    scope.ensure_open().unwrap();
    assert_eq!(
        team.caller_member_handle(&spec.child).as_deref(),
        Some("worker")
    );
    let plan = team.begin_retire_scope(id, false).unwrap();
    let result = plan.execute(&team).await.unwrap();
    assert!(team.live_parent(&spec.child.session_id).is_none());
    assert_eq!(result.detached_persistent_members, 1);
    assert_eq!(result.closed_memory_members, 0);
    assert!(team.rebind_scope_blockers(id).is_none());
    assert!(!team.is_live_delegated_child(&spec.child.session_id));
    let next = TeamScope::new(scope.root.clone(), 3, 4, scope.host_handle.clone());
    team.registry().roots.insert(id.clone(), next.clone());
    team.on_root_closed(&scope);
    assert!(team.registry().is_current(&next));
    assert!(!team.registry().is_current(&scope));
}

#[tokio::test]
async fn retirement_refuses_pending_running_and_evicting_members() {
    let (team, scope, spec) = fixture(true);
    let id = &scope.root.session_id;
    let child = &spec.child.session_id;
    let rejected = || {
        let err = team.begin_retire_scope(id, true).err().unwrap();
        assert_eq!(err.kind(), Some(FaultKind::SessionTeamScopeActive));
        assert!(team.registry().is_current(&scope));
    };
    team.registry()
        .pending_creates
        .entry(id.clone())
        .or_default()
        .insert("reserved".into());
    rejected();
    team.registry().pending_creates.remove(id);
    scope.entries().get_mut(child).unwrap().active_spec = Some(spec.clone());
    rejected();
    scope.entries().get_mut(child).unwrap().active_spec = None;
    team.registry().evicting.insert(child.clone());
    rejected();
    team.registry().evicting.remove(child);
    team.registry()
        .retained_lru
        .push_back((Arc::downgrade(&scope), spec.child.clone()));
    let plan = team.begin_retire_scope(id, false).unwrap();
    assert!(matches!(plan.members.as_slice(), [Retirement::ReleaseMemory(s)] if s == &spec.child));
    assert_eq!(team.registry().retained_lru.len(), 1);
    drop(plan);
    scope.ensure_open().unwrap();
    assert_eq!(team.live_parent(child), Some(scope.root.clone()));
    let plan = team.begin_retire_scope(id, false).unwrap();
    // Reclamation reaches the intentionally unavailable fixture Host only after revoke.
    assert!(plan.execute(&team).await.is_err());
    assert!(team.registry().retained_lru.is_empty());
}

#[tokio::test]
async fn failed_drain_keeps_obligation_and_denies_rebind_until_explicit_retry() {
    let (team, scope, spec) = fixture(false);
    let id = &scope.root.session_id;
    scope
        .work
        .lock()
        .unwrap()
        .pending
        .push_back(Arc::new(PendingHandoff {
            spec,
            text: "completed".into(),
            outcome: Some(TurnOutcome::Completed),
            terminal_turn_id: None,
        }));
    assert!(team.begin_retire_scope(id, false).is_err());
    let plan = team.begin_retire_scope(id, true).unwrap();
    assert_eq!(plan.handoffs.len(), 1);
    assert!(team.begin_retire_scope(id, true).is_err());
    // The unavailable Host cannot accept a result. The sealed scope retains it.
    assert!(plan.execute(&team).await.is_err());
    assert_eq!(team.rebind_scope_blockers(id).unwrap().pending_handoffs, 1);
    assert!(team.begin_retire_scope(id, false).is_err());
    assert_eq!(team.begin_retire_scope(id, true).unwrap().handoffs.len(), 1);
}
