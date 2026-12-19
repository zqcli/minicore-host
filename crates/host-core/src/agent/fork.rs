use super::create::CreationOrigin;
use super::*;
use crate::persistence::disk;
use crate::storage::{HistoryRecord, SessionData, SessionRecord};

pub(super) struct SessionForkSeed {
    pub(super) config: SessionConfig,
    pub(super) agent_revision: ConfigRevision,
    pub(super) prompt_inheritance: PromptInheritance,
    pub(super) tree_parent: Option<SessionRef>,
    pub(super) origin: SessionForkOrigin,
    pub(super) records: Vec<HistoryRecord>,
}

impl AgentOwner {
    pub(crate) async fn fork_session(
        self: &Arc<Self>,
        caller: &CallerContext,
        source: &SessionId,
        req: SessionForkRequest,
    ) -> Result<SessionRef, Fault> {
        let session = self
            .access
            .accept_business(caller, || self.session(source))?;
        let (info, prompt_inheritance) = session.fork_info(caller)?;
        self.resources_owned()?
            .current()?
            .ensure_driver(&info.config.source)?;
        // Freeze the accepted source; export materializes proven legacy origins
        // before branch selection renumbers physical record positions.
        if info.agent_id != self.id
            || matches!(req.binding,BindingExpectation::Revision{binding_revision} if binding_revision!=info.binding_revision)
        {
            return Err(Fault::new(
                FaultKind::SessionBindingConflict,
                "Session binding changed",
            ));
        }
        let mut records = session
            .export_for_fork(
                caller,
                req.turn_id.clone(),
                BindingExpectation::Revision {
                    binding_revision: info.binding_revision,
                },
            )
            .await?;
        // With no prior binding or inherited branch, all historical records
        // without explicit provenance predate the first ownership change.
        if info.binding_revision == 0 && info.forked_from.is_none() {
            for row in &mut records {
                row.execution.get_or_insert_with(|| HistoryExecutionOrigin {
                    agent_id: info.agent_id.clone(),
                    source: info.config.source.clone(),
                    usage_scope: UsageScope::for_source(&info.config.source),
                });
            }
        }
        let (op, placement, turn_id, len) = (
            req.operation_id.clone(),
            req.placement,
            req.turn_id.clone(),
            records.len(),
        );
        let src_ref = SessionRef {
            agent_id: self.id.clone(),
            session_id: source.clone(),
        };
        let fork = SessionForkSeed {
            config: info.config,
            agent_revision: info.agent_config_revision,
            prompt_inheritance,
            tree_parent: match placement {
                SessionForkPlacement::Child => Some(src_ref.clone()),
                SessionForkPlacement::Sibling => info.tree_parent,
            },
            origin: SessionForkOrigin {
                session: src_ref,
                turn_id: req.turn_id,
            },
            records,
        };
        let receipt = self
            .create_session_internal(
                Some(caller),
                req.operation_id,
                SessionOptions {
                    mode: Some(info.mode),
                    overrides: None,
                },
                None,
                CreationOrigin::SessionRequest,
                Some(fork),
            )
            .await?;
        if let CreateStep::Failed { error } = receipt.result.steps.session {
            return Err(error);
        }
        let sid = receipt.session_id.ok_or_else(|| {
            Fault::new(
                FaultKind::AgentInternalUnexpected,
                "Session copy finished without a Session",
            )
        })?;
        self.session_forked_record(&sid, source, turn_id.as_ref(), placement, len, &op)
            .emit();
        Ok(SessionRef {
            agent_id: self.id.clone(),
            session_id: sid,
        })
    }

    pub(super) async fn persist_new_session(
        &self,
        id: &SessionId,
        mode: StorageMode,
        agent_revision: ConfigRevision,
        config: SessionConfig,
        prompt_inheritance: PromptInheritance,
        mut fork: Option<SessionForkSeed>,
    ) -> Result<Arc<SessionController>, Fault> {
        if mode == StorageMode::Persistent {
            let store = self
                .access
                .host_owned()?
                .store()
                .ok_or_else(|| {
                    Fault::new(
                        FaultKind::HostStorageUnavailable,
                        "persistent Host is unavailable",
                    )
                })?
                .session(id.clone(), mode);
            let now = Timestamp::now();
            let f = fork.as_ref();
            let data = SessionData {
                tree_parent: f.and_then(|s| s.tree_parent.clone()),
                forked_from: f.map(|s| s.origin.clone()),
                inherited_history_len: f.map_or(0, |s| s.records.len() as u64),
                created_at: now,
                last_activity_at: now,
                title: None,
                first_user_preview: f.and_then(|s| SessionController::history_preview(&s.records)),
                last_outcome: f.and_then(|s| SessionController::history_last_outcome(&s.records)),
                mode,
                agent_config_revision: agent_revision,
                config_revision: 0,
                effective_config: config,
                prompt_inheritance,
                parent: None,
                delegation_root: None,
                binding_revision: 0,
                legacy_origin: None,
                external_continuity: ExternalContinuity::None {},
                external_context: None,
                closed: None,
            };
            let record = SessionRecord::new(id.clone(), self.id.clone(), data);
            let (save_store, save_record) = (store.clone(), record.clone());
            let inherited = fork
                .as_mut()
                .map(|s| std::mem::take(&mut s.records))
                .unwrap_or_default();
            disk(FaultKind::SessionHistoryWriteFailed, move || {
                save_store.create_with_history(&save_record, inherited)
            })
            .await?;
            Ok(SessionController::from_record(
                record,
                store,
                self.host_id.clone(),
                self.incarnation.clone(),
                Arc::clone(&self.access),
                self.resources_owned()?,
                Arc::clone(&self.enabled),
                self.lifecycle_epoch(),
                false,
            ))
        } else {
            let s = SessionController::new(
                id.clone(),
                self.id.clone(),
                self.host_id.clone(),
                self.incarnation.clone(),
                config,
                Arc::clone(&self.access),
                self.resources_owned()?,
                Arc::new(MemoryHistory::default()),
                Vec::new(),
                0,
                Arc::clone(&self.enabled),
                self.lifecycle_epoch(),
                None,
            );
            match fork {
                Some(f) => s
                    .with_fork_origin(f.tree_parent, f.origin)
                    .with_fork_history(f.records),
                None => Ok(s),
            }
        }
    }
}
