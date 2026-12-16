use super::*;
use crate::extensions::{CommandContext, CommandSessionContext, finalize_command_output};

impl Host {
    pub async fn extension_call(
        &self,
        caller: &CallerContext,
        req: ExtensionCallRequest,
    ) -> Result<ExtensionCallResult, Fault> {
        // Admission fences operator loss and shutdown. The snapshot and lease
        // come from one publication, even when a reload races command lookup.
        let (snapshot, lease) = self.access.accept_business(caller, || {
            let (snapshot, lease) = self.configuration.acquire_generation()?;
            if req
                .expected_revision
                .is_some_and(|r| r != snapshot.revision)
            {
                return Err(Fault::new(
                    FaultKind::HostConfigConflict,
                    "Host configuration changed",
                ));
            }
            Ok((snapshot, lease))
        })?;
        let resources = ConfigurationOwner::resources(&snapshot)?;
        let binding = resources
            .extension_command(&req.extension_id, &req.command)
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::HostMethodUnavailable,
                    "extension or command is disabled or not registered",
                )
            })?;
        let session = match req.session {
            Some(session) => {
                let info = self.session_info(caller, &session)?;
                if req
                    .expected_session_revision
                    .is_some_and(|r| r != info.config_revision)
                {
                    return Err(Fault::new(
                        FaultKind::SessionConfigConflict,
                        "Session configuration changed",
                    ));
                }
                Some(CommandSessionContext {
                    session,
                    agent_id: info.agent_id,
                    session_config_revision: info.config_revision,
                    workspace_root: info.config.workspace.map(|workspace| workspace.path.into()),
                })
            }
            None if binding.description.requires_session
                || req.expected_session_revision.is_some() =>
            {
                return Err(Fault::new(
                    FaultKind::SessionResourceMissing,
                    "extension call requires a Session",
                ));
            }
            None => None,
        };
        let provider = binding.provider.clone();
        let ctx = CommandContext {
            host_id: self.id.clone(),
            host_incarnation: self.incarnation.clone(),
            config_revision: snapshot.revision,
            operation_id: req.operation_id,
            command: req.command,
            args: req.args,
            action: req.action,
            cursor: req.cursor,
            session,
            cancel: lease.cancellation(),
        };
        // Accepted work owns the generation through completion, independently
        // of the caller's wait deadline or connection lifetime.
        tokio::spawn(async move {
            let _lease = lease;
            let output = provider.call(ctx.clone()).await?;
            Ok(finalize_command_output(&ctx, req.extension_id, output))
        })
        .await
        .map_err(|_| {
            Fault::new(
                FaultKind::HostInternalUnexpected,
                "extension command task failed; side effects unknown",
            )
        })?
    }
}
