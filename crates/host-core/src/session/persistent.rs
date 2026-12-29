//! Persistent Session construction from disk records and fork/parent builders.
use super::*;
use crate::backend::JournalHistory;

impl SessionController {
    pub(crate) fn set_creation_facts_owned(
        &self,
        creator: Option<SessionId>,
        title: Option<String>,
    ) {
        let mut s = self.lock();
        s.info.created_by_session_id = creator;
        s.info.title = title;
    }
    pub(crate) fn seed_metadata_revision(&self, floor: u64) {
        let mut s = self.lock();
        s.metadata_revision = s.metadata_revision.max(floor);
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_record(
        record: SessionRecord,
        store: SessionStore,
        host_id: HostId,
        incarnation: HostIncarnation,
        access: Arc<ConnectionRegistry>,
        resources: impl Into<OwnerResources>,
        enabled: Arc<AtomicBool>,
        agent_lifecycle_epoch: u64,
        reopened: bool,
    ) -> Arc<Self> {
        let backend: Arc<dyn HistoryBackend> = Arc::new(JournalHistory::new(store.clone()));
        let mut owner = Self::new(
            record.id.clone(),
            record.agent_id.clone(),
            host_id,
            incarnation,
            record.data.effective_config.clone(),
            access,
            resources,
            backend,
            Vec::new(),
            record.data.binding_revision,
            enabled,
            agent_lifecycle_epoch,
            Some(store.clone()),
            record.data.origin.clone(),
        );
        let mutable = Arc::get_mut(&mut owner).expect("new unpublished Session");
        *mutable.root_lease.get_mut().expect("lease poisoned") = Some(Arc::new(store.clone()));
        let s = mutable.state.get_mut().expect("Session mutex poisoned");
        s.metadata.record_base = Some(record.clone());
        s.live_output.edits_complete = !reopened;
        s.info.created_at = record.data.created_at;
        s.info.last_activity_at = record.data.last_activity_at;
        s.info.title = record.data.title.clone();
        s.info.first_user_preview = record.data.first_user_preview.clone();
        s.runner.last_outcome = record.data.last_outcome;
        s.info.tree_parent = record.data.tree_parent.clone();
        s.info.forked_from = record.data.forked_from.clone();
        s.transcript.inherited_len = record.data.inherited_history_len;
        s.transcript.preview_needs_history = reopened && s.info.first_user_preview.is_none();
        s.info.config_revision = record.data.config_revision;
        s.info.agent_config_revision = record.data.agent_config_revision;
        s.info.created_by_session_id = record.data.created_by_session_id.clone();
        s.info.delegated_by = record.data.parent.clone();
        s.info.delegation_root = record.data.delegation_root.clone();
        s.external.continuity = record.data.external_continuity.clone();
        s.external.recovery = record.external_recovery.clone();
        s.external.creation = record.external_creation.clone();
        s.info.external_continuity = s.external.continuity.clone();
        s.compactor.prompt_inheritance = record.data.prompt_inheritance;
        s.external.context = record.data.external_context.clone();
        if let Some(closed) = &record.data.closed {
            s.lifecycle.end_reason = Some(closed.reason.clone());
            s.lifecycle.lifecycle = SessionLifecycle::Closed;
        }
        mutable.snapshots.send_replace(Self::make_snapshot(
            s,
            &mutable.host_id,
            &mutable.incarnation,
            &s.binding.agent_id,
            &mutable.id,
        ));
        owner
    }

    pub(crate) fn storage_mode(&self) -> StorageMode {
        self.backend.mode()
    }

    pub(crate) fn notify_parent_on_change(mut self: Arc<Self>, changed: Arc<Notify>) -> Arc<Self> {
        Arc::get_mut(&mut self)
            .expect("unpublished Session")
            .parent_changed = Some(changed);
        self
    }

    pub(crate) fn hold_root(mut self: Arc<Self>, lease: Option<Arc<dyn Send + Sync>>) -> Arc<Self> {
        *Arc::get_mut(&mut self)
            .expect("unpublished Session")
            .root_lease
            .get_mut()
            .expect("lease poisoned") = lease;
        self
    }

    pub(crate) fn with_fork_origin(
        mut self: Arc<Self>,
        parent: Option<SessionRef>,
        origin: SessionForkOrigin,
    ) -> Arc<Self> {
        let s = Arc::get_mut(&mut self)
            .expect("unpublished Session")
            .state
            .get_mut()
            .expect("Session mutex poisoned");
        s.info.tree_parent = parent;
        s.info.forked_from = Some(origin);
        self
    }
}
