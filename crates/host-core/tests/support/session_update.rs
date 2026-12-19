//! Public update acceptance followed by observable metadata completion.
use minicore_host_core::{CallerContext, Host, SessionInfo};
use minicore_host_protocol::*;

pub async fn commit_session_config(
    host: &Host,
    caller: &CallerContext,
    target: &SessionRef,
    expected_revision: u64,
    patch: &SessionConfigPatch,
) -> Result<SessionInfo, Fault> {
    host.session_update(
        caller,
        SessionUpdateRequest {
            binding: BindingExpectation::Current {},
            target: target.session_id.clone().into(),
            operation_id: OperationId::new().unwrap(),
            expected_config_revision: expected_revision,
            changes: SessionUpdateChanges {
                config: patch.clone(),
                ..Default::default()
            },
        },
    )
    .await?;
    host.session_info(caller, &SessionTarget::from(target))
}
