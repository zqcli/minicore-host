use super::*;
use crate::extensions::{CommandContext, CommandSessionContext};
use minicore_host_protocol::ExtensionCommandScope;

impl Host {
    pub async fn extension_call(
        &self,
        caller: &CallerContext,
        req: ExtensionCallRequest,
    ) -> Result<ExtensionCallResult, Fault> {
        self.run_extension_call(caller, req)
            .await
            .map_err(Fault::ensure_diagnostic_id)
    }

    async fn run_extension_call(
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
        let session = match binding.description.scope {
            ExtensionCommandScope::Host => {
                if req.session.is_some() || req.expected_session_revision.is_some() {
                    return Err(Fault::new(
                        FaultKind::SessionInputInvalid,
                        "Host command does not accept Session context",
                    ));
                }
                None
            }
            ExtensionCommandScope::Session => {
                let session = req.session.ok_or_else(|| {
                    Fault::new(
                        FaultKind::SessionResourceMissing,
                        "extension call requires a Session",
                    )
                })?;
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
        };
        let provider = binding.provider.clone();
        let ctx = CommandContext {
            host_id: self.id.clone(),
            host_incarnation: self.incarnation.clone(),
            config_revision: snapshot.revision,
            operation_id: req.operation_id.clone(),
            command: req.command.clone(),
            args: req.args,
            revision_token: req.revision_token,
            cursor: req.cursor,
            session,
            cancel: lease.cancellation(),
        };
        // Accepted work owns the generation through completion, independently
        // of the caller's wait deadline or connection lifetime.
        tokio::spawn(async move {
            let _lease = lease;
            let host_incarnation = ctx.host_incarnation.clone();
            let config_revision = ctx.config_revision;
            let output = provider.call(ctx).await?;
            Ok(ExtensionCallResult {
                host_incarnation,
                config_revision,
                operation_id: req.operation_id,
                extension_id: req.extension_id,
                command: req.command,
                data: output.data,
                revision_token: output.revision_token,
                next_cursor: output.next_cursor,
            })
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
