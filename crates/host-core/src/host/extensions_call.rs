use super::*;
use crate::extensions::CommandContext;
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
                let target = req.session.ok_or_else(|| {
                    Fault::new(
                        FaultKind::SessionResourceMissing,
                        "extension call requires a Session",
                    )
                })?;
                // Only Session commands resolve the target. Pin Current at admission,
                // then capture the immutable command context at that revision.
                let (session, binding_revision) = self.access.accept_business(caller, || {
                    let session = self.lookup_session(&target.session_id)?;
                    let revision = session.check_binding_owned(target.binding)?;
                    Ok((session, revision))
                })?;
                let context = session
                    .command_context(caller, BindingExpectation::Revision { binding_revision })?;
                if req
                    .expected_session_revision
                    .is_some_and(|r| r != context.session_config_revision)
                {
                    return Err(Fault::new(
                        FaultKind::SessionConfigConflict,
                        "Session configuration changed",
                    ));
                }
                Some(context)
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
